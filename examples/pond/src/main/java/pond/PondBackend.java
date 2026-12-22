package pond;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.hivemq.client.mqtt.MqttClient;
import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt3.Mqtt3AsyncClient;
import com.hivemq.client.mqtt.mqtt3.message.publish.Mqtt3Publish;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * A deliberately small shrimp pond backend for gatewayprobe to test. It is a test subject, not a reference design:
 * for example, the database write and the Kafka message are not atomic.
 *
 * <p>Set POND_FAULT to dedupe, boundary, validation, late or outage to plant a bug that the scenarios should catch.
 */
public final class PondBackend {
    private static final BigDecimal LOW_OXYGEN = new BigDecimal("4.0");
    private static final Map<String, BigDecimal[]> RANGES = Map.of(
            "do", range("0", "20"), "ph", range("0", "14"),
            "temperature", range("-5", "60"), "salinity", range("0", "60"));

    private final ObjectMapper json = new ObjectMapper();
    private final String fault = env("POND_FAULT", "");
    private final String token = env("POND_TOKEN", "dev-token");
    private Connection db;
    private final KafkaProducer<String, String> kafka;
    private final Mqtt3AsyncClient mqtt;

    public static void main(String[] args) throws Exception {
        new PondBackend().start();
    }

    private PondBackend() throws Exception {
        db = connect();
        try (var s = db.createStatement()) {
            s.execute("create table if not exists reading (message_id text primary key, pond_id text not null, "
                    + "measured_at timestamptz not null, dissolved_oxygen numeric not null, ph numeric not null, "
                    + "temperature numeric not null, salinity numeric not null)");
        }
        Properties props = new Properties();
        props.put("bootstrap.servers", env("KAFKA", "localhost:29092"));
        try (Admin admin = Admin.create(props)) {
            var existing = admin.listTopics().names().get();
            admin.createTopics(List.of("telemetry.accepted", "telemetry.rejected").stream()
                    .filter(t -> !existing.contains(t)).map(t -> new NewTopic(t, 3, (short) 1)).toList()).all().get();
        }
        kafka = new KafkaProducer<>(props, new StringSerializer(), new StringSerializer());
        mqtt = MqttClient.builder().useMqttVersion3().identifier("pond-backend")
                .serverHost(env("MQTT_HOST", "localhost")).serverPort(Integer.parseInt(env("MQTT_PORT", "21883")))
                .automaticReconnectWithDefaultConfig().buildAsync();
    }

    /** Short timeouts, so that a database that stops answering is noticed. */
    private static Connection connect() throws SQLException {
        Properties props = new Properties();
        props.putAll(Map.of("user", "pond", "password", "pond", "connectTimeout", "2", "socketTimeout", "3"));
        return DriverManager.getConnection(env("DB_URL", "jdbc:postgresql://localhost:25432/pond"), props);
    }

    private void start() throws Exception {
        ExecutorService worker = Executors.newSingleThreadExecutor();
        mqtt.connectWith().cleanSession(false).send().get();
        mqtt.subscribeWith().topicFilter("ponds/+/telemetry").qos(MqttQos.AT_LEAST_ONCE)
                .callback(this::receive).executor(worker).manualAcknowledgement(true).send().get();
        mqtt.subscribeWith().topicFilter("ponds/+/status").qos(MqttQos.AT_LEAST_ONCE)
                .callback(this::gatewayStatus).send().get();
        HttpServer server = HttpServer.create(new InetSocketAddress(8080), 0);
        server.createContext("/", this::serve);
        server.start();
        System.out.println("Pond backend ready" + (fault.isEmpty() ? "" : " with planted fault: " + fault));
    }

    /** Acknowledges a reading only after it is stored, so the broker keeps it while the database is away. */
    private void receive(Mqtt3Publish message) {
        while (true) {
            try {
                process(message);
                message.acknowledge();
                return;
            } catch (SQLException e) {
                System.err.println("Database unavailable: " + e.getMessage());
                if (!reconnect() && fault.equals("outage")) {
                    message.acknowledge();
                    return;
                }
            }
        }
    }

    private void process(Mqtt3Publish message) throws SQLException {
        String pond = message.getTopic().getLevels().get(1);
        String text = new String(message.getPayloadAsBytes(), StandardCharsets.UTF_8);
        try {
            JsonNode reading = json.readTree(text);
            String problem = problem(reading);
            if (problem != null) {
                reject(pond, problem, text);
            } else if (store(pond, reading)) {
                accept(pond, reading);
            }
        } catch (JsonProcessingException e) {
            reject(pond, "invalid json", text);
        }
    }

    private synchronized boolean reconnect() {
        try {
            Thread.sleep(300);
            db.close();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (SQLException e) {
            // It was broken already.
        }
        try {
            db = connect();
            return true;
        } catch (SQLException e) {
            System.err.println("Still unavailable: " + e.getMessage());
            return false;
        }
    }

    private void gatewayStatus(Mqtt3Publish message) {
        if (!message.isRetain() && new String(message.getPayloadAsBytes(), StandardCharsets.UTF_8).equals("offline")) {
            String pond = message.getTopic().getLevels().get(1);
            alarm(pond, json.createObjectNode().put("type", "GATEWAY_OFFLINE").put("pondId", pond));
        }
    }

    private void alarm(String pond, ObjectNode alarm) {
        mqtt.publishWith().topic("ponds/" + pond + "/alarm").qos(MqttQos.AT_LEAST_ONCE)
                .payload(alarm.toString().getBytes(StandardCharsets.UTF_8)).send();
    }

    private String problem(JsonNode reading) {
        if (!reading.path("messageId").isTextual()) {
            return "messageId is required";
        }
        try {
            Instant.parse(reading.path("ts").asText());
        } catch (DateTimeParseException e) {
            return "ts is not a timestamp";
        }
        for (var e : RANGES.entrySet()) {
            JsonNode value = reading.path(e.getKey());
            if (!value.isNumber()) {
                return e.getKey() + " is not a number";
            }
            BigDecimal v = value.decimalValue();
            if (!fault.equals("validation")
                    && (v.compareTo(e.getValue()[0]) < 0 || v.compareTo(e.getValue()[1]) > 0)) {
                return e.getKey() + " is out of range";
            }
        }
        return null;
    }

    /** Returns false for a message that was already stored: gateways resend after a lost connection. */
    private synchronized boolean store(String pond, JsonNode r) throws SQLException {
        String id = r.get("messageId").asText();
        try (PreparedStatement s = db.prepareStatement(
                "insert into reading values (?, ?, ?, ?, ?, ?, ?) on conflict do nothing")) {
            s.setString(1, fault.equals("dedupe") ? id + "-" + System.nanoTime() : id);
            s.setString(2, pond);
            s.setTimestamp(3, Timestamp.from(Instant.parse(r.get("ts").asText())));
            s.setBigDecimal(4, r.get("do").decimalValue());
            s.setBigDecimal(5, r.get("ph").decimalValue());
            s.setBigDecimal(6, r.get("temperature").decimalValue());
            s.setBigDecimal(7, r.get("salinity").decimalValue());
            return s.executeUpdate() == 1;
        }
    }

    private void accept(String pond, JsonNode reading) {
        ObjectNode event = reading.deepCopy();
        event.put("pondId", pond);
        kafka.send(new ProducerRecord<>("telemetry.accepted", pond, event.toString()));
        int comparison = reading.get("do").decimalValue().compareTo(LOW_OXYGEN);
        if (comparison < 0 || (comparison == 0 && fault.equals("boundary"))) {
            ObjectNode alarm = json.createObjectNode().put("type", "LOW_OXYGEN").put("pondId", pond);
            alarm.set("do", reading.get("do"));
            alarm(pond, alarm);
        }
    }

    private void reject(String pond, String reason, String text) {
        ObjectNode event = json.createObjectNode().put("pondId", pond).put("reason", reason).put("payload", text);
        kafka.send(new ProducerRecord<>("telemetry.rejected", pond, event.toString()));
    }

    private void serve(HttpExchange http) throws IOException {
        try (http) {
            String[] path = http.getRequestURI().getPath().split("/");
            if (path.length == 2 && path[1].equals("health")) {
                reply(http, 200, json.createObjectNode().put("status", "UP"));
            } else if (!authorized(http)) {
                reply(http, 401, json.createObjectNode().put("error", "unauthorized"));
            } else if (path.length == 2 && path[1].equals("login")
                    && token.equals(json.readTree(http.getRequestBody()).path("password").asText())) {
                http.getResponseHeaders().set("Set-Cookie", "session=" + token + "; Path=/; HttpOnly; Secure");
                reply(http, 200, json.createObjectNode().put("ok", true));
            } else if (path.length == 4 && path[1].equals("ponds") && path[3].equals("latest")) {
                ObjectNode latest;
                try {
                    latest = latest(path[2]);
                } catch (SQLException e) {
                    reply(http, 503, json.createObjectNode().put("error", "database unavailable"));
                    return;
                }
                reply(http, latest == null ? 404 : 200,
                        latest == null ? json.createObjectNode().put("error", "no readings") : latest);
            } else {
                reply(http, 404, json.createObjectNode().put("error", "not found"));
            }
        }
    }

    private synchronized ObjectNode latest(String pond) throws SQLException {
        String order = fault.equals("late") ? "ctid" : "measured_at";
        try (PreparedStatement s = db.prepareStatement(
                "select * from reading where pond_id = ? order by " + order + " desc limit 1")) {
            s.setString(1, pond);
            try (ResultSet r = s.executeQuery()) {
                return !r.next() ? null : json.createObjectNode()
                        .put("pondId", pond)
                        .put("ts", r.getTimestamp("measured_at").toInstant().toString())
                        .put("do", r.getBigDecimal("dissolved_oxygen"))
                        .put("ph", r.getBigDecimal("ph"))
                        .put("temperature", r.getBigDecimal("temperature"))
                        .put("salinity", r.getBigDecimal("salinity"));
            }
        }
    }

    private boolean authorized(HttpExchange http) {
        String cookies = http.getRequestHeaders().getFirst("Cookie");
        return ("Bearer " + token).equals(http.getRequestHeaders().getFirst("Authorization"))
                || (cookies != null && List.of(cookies.split("; ?")).contains("session=" + token));
    }

    private void reply(HttpExchange http, int status, ObjectNode body) throws IOException {
        byte[] bytes = json.writeValueAsBytes(body);
        http.getResponseHeaders().set("Content-Type", "application/json");
        http.sendResponseHeaders(status, bytes.length);
        http.getResponseBody().write(bytes);
    }

    private static BigDecimal[] range(String min, String max) {
        return new BigDecimal[] {new BigDecimal(min), new BigDecimal(max)};
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isEmpty() ? fallback : value;
    }
}
