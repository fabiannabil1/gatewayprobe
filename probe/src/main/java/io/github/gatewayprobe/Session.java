package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.hivemq.client.mqtt.mqtt3.Mqtt3AsyncClient;
import io.github.gatewayprobe.Suite.Step;
import java.io.IOException;
import java.net.CookieManager;
import java.net.CookiePolicy;
import java.net.CookieStore;
import java.net.HttpCookie;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/** The connections, variables and cookies of one scenario, and the steps that use them. */
final class Session implements AutoCloseable {
    private static final Duration DEFAULT_WINDOW = Duration.ofSeconds(5);
    private static final long RETRY_MILLIS = 100;
    private static final int MAX_LOGGED_PUBLISHES = 50;

    private final JsonNode config;
    private final Timeline timeline;
    private final Map<String, JsonNode> vars = new HashMap<>();
    private final MqttLink mqtt;
    private final KafkaLink kafka;
    private final NetworkLink network;
    private final SerialLink serial;
    private final HttpClient http;
    private Connection reading;
    private Connection writing;
    private int stepNumber;

    Session(JsonNode config, Timeline timeline, Map<String, JsonNode> variables) {
        this.config = config;
        this.timeline = timeline;
        this.mqtt = new MqttLink(config.path("mqtt"), timeline);
        this.kafka = new KafkaLink(config.path("kafka"), timeline);
        this.network = new NetworkLink(config.path("net"), timeline);
        this.serial = new SerialLink(config.path("serial"), timeline);
        // HTTP/1.1 only: by default Java asks plain HTTP servers to upgrade to HTTP/2, and some, such as Next.js,
        // never reply.
        this.http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10)).cookieHandler(cookies()).build();
        vars.put("runId", JsonNodeFactory.instance.textNode(UUID.randomUUID().toString().substring(0, 8)));
        variables.forEach((name, value) -> vars.put(name, Templates.expand(value, vars)));
    }

    /** Listens before the first step, so a fast system cannot answer before the expectation is reached. */
    void listen(List<Step> steps) {
        for (Step step : steps) {
            String action = step.action();
            if (action.startsWith("mqtt.expect")) {
                mqtt.subscribe(topic(step), step.args().path("retained").asBoolean());
            } else if (action.startsWith("kafka.expect")) {
                kafka.subscribe(topic(step));
            } else if (action.startsWith("serial.")) {
                serial.open();
            }
        }
    }

    private String topic(Step step) {
        return Templates.expand(step.args().get("topic"), vars).asText();
    }

    void run(Step step) {
        stepNumber++;
        timeline.add("step", stepNumber + ". " + step.action());
        if (!step.action().contains(".expect")) {
            mqtt.recorders().forEach(Recorder::mark);
            kafka.recorders().forEach(Recorder::mark);
            if (serial.recorder() != null) {
                serial.recorder().mark();
            }
        }
        try {
            perform(step);
        } catch (ExpectationFailed e) {
            throw new ExpectationFailed("Step " + stepNumber + " (" + step.action() + "): " + e.getMessage());
        } catch (ProbeException e) {
            throw new ProbeException("Step " + stepNumber + " (" + step.action() + "): " + e.getMessage(), e);
        }
    }

    private void perform(Step step) {
        if (step.action().equals("mqtt.publish")) {
            publishMqtt(step.args());
            return;
        }
        JsonNode args = Templates.expand(step.args(), vars);
        switch (step.action()) {
            case "mqtt.expect" -> expect(mqttRecorder(args), args);
            case "mqtt.expectNone" -> expectNone(mqttRecorder(args), args);
            case "device.connect" -> mqtt.connectDevice(args);
            case "device.drop" -> mqtt.dropDevice(args.get("id").asText());
            case "device.disconnect" -> mqtt.disconnectDevice(args.get("id").asText());
            case "kafka.publish" -> kafka.publish(args.get("topic").asText(),
                    args.hasNonNull("key") ? args.get("key").asText() : null, Json.toPayload(args.get("payload")));
            case "kafka.expect" -> expect(kafkaRecorder(args), args);
            case "kafka.expectNone" -> expectNone(kafkaRecorder(args), args);
            case "serial.write" -> serial.write(args.get("text").asText());
            case "serial.expect" -> expect(serial.recorder(), args);
            case "serial.expectNone" -> expectNone(serial.recorder(), args);
            case "net.cut" -> network.cut(args.get("proxy").asText());
            case "net.hang" -> network.hang(args.get("proxy").asText());
            case "net.slow" -> network.slow(args.get("proxy").asText(), Durations.parse(args.get("latency").asText()),
                    args.has("jitter") ? Durations.parse(args.get("jitter").asText()) : Duration.ZERO);
            case "net.restore" -> network.restore();
            case "http.request" -> retry(args, () -> request(args));
            case "sql.expect" -> retry(args, () -> query(args));
            case "sql.execute" -> execute(args);
            case "wait" -> sleep(Durations.parse(args.asText()).toMillis());
            default -> throw new ProbeException("Unknown action " + step.action());
        }
    }

    private Recorder mqttRecorder(JsonNode args) {
        return listening(mqtt.recorder(args.get("topic").asText(), args.path("retained").asBoolean()), args);
    }

    private Recorder kafkaRecorder(JsonNode args) {
        return listening(kafka.recorder(args.get("topic").asText()), args);
    }

    private static Recorder listening(Recorder recorder, JsonNode args) {
        if (recorder == null) {
            throw new ProbeException("Not listening to '" + args.get("topic").asText() + "'. Topics must be known "
                    + "before the first step, so they cannot use saved variables; from Java, call listen first");
        }
        return recorder;
    }

    private void expect(Recorder recorder, JsonNode args) {
        Duration window = window(args, "within");
        boolean fresh = args.path("fresh").asBoolean();
        if (args.has("sequence")) {
            recorder.expectSequence(args.get("sequence"), window, fresh);
        } else if (args.has("count")) {
            recorder.expectExactly(args.get("count").asInt(), args.get("match"), window, fresh);
        } else {
            recorder.expectSome(args.get("match"), window, fresh);
        }
    }

    private void expectNone(Recorder recorder, JsonNode args) {
        recorder.expectExactly(0, args.get("match"), window(args, "during"), args.path("fresh").asBoolean());
    }

    /**
     * Expands templates for every message, so <code>${i}</code>, <code>${client}</code> and <code>${uuid}</code>
     * differ each time. Messages of one client stay in order; clients send side by side.
     */
    private void publishMqtt(JsonNode raw) {
        int repeat = number(raw, "repeat", 1);
        int clients = number(raw, "clients", 1);
        long interval = raw.has("interval") ? Durations.parse(raw.get("interval").asText()).toMillis() : 0;
        List<Mqtt3AsyncClient> senders = raw.has("clients") ? mqtt.openMany(clients)
                : List.of(mqtt.sender(raw.has("as") ? Templates.expand(raw.get("as"), vars).asText() : null));
        List<CompletableFuture<?>> publishing = new ArrayList<>();
        boolean each = (long) repeat * clients <= MAX_LOGGED_PUBLISHES;
        for (int i = 1; i <= repeat; i++) {
            for (int c = 1; c <= clients; c++) {
                Map<String, JsonNode> local = new HashMap<>(vars);
                local.put("i", JsonNodeFactory.instance.numberNode(i));
                local.put("client", JsonNodeFactory.instance.numberNode(c));
                JsonNode args = Templates.expand(raw, local);
                String topic = args.get("topic").asText();
                String payload = Json.toPayload(args.get("payload"));
                if (each) {
                    timeline.add("mqtt →", topic + " " + payload);
                } else if (publishing.isEmpty()) {
                    timeline.add("mqtt →", repeat * clients + " messages from " + clients + " client(s), first: "
                            + topic + " " + payload);
                }
                publishing.add(mqtt.publish(senders.get(c - 1), topic, payload, args.path("qos").asInt(1),
                        args.path("retain").asBoolean()));
            }
            if (interval > 0 && i < repeat) {
                sleep(interval);
            }
        }
        publishing.forEach(mqtt::finish);
    }

    private int number(JsonNode raw, String key, int fallback) {
        return raw.has(key) ? Templates.expand(raw.get(key), vars).asInt() : fallback;
    }

    private void request(JsonNode args) {
        String method = args.path("method").asText("GET");
        String url = config.path("http").path("baseUrl").asText() + args.get("path").asText();
        HttpResponse<String> response;
        try {
            HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30));
            if (args.has("body")) {
                request.setHeader("Content-Type", "application/json");
            }
            config.path("http").path("headers").fields()
                    .forEachRemaining(h -> request.setHeader(h.getKey(), h.getValue().asText()));
            args.path("headers").fields()
                    .forEachRemaining(h -> request.setHeader(h.getKey(), h.getValue().asText()));
            request.method(method, args.has("body")
                    ? HttpRequest.BodyPublishers.ofString(Json.toPayload(args.get("body")))
                    : HttpRequest.BodyPublishers.noBody());
            response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        } catch (IllegalArgumentException | IOException e) {
            throw new ProbeException(method + " " + url + " failed: " + e, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ProbeException("Interrupted during " + method + " " + url);
        }
        timeline.add("http", method + " " + url + " → " + response.statusCode() + " " + response.body());
        int status = args.path("status").asInt(200);
        if (response.statusCode() != status) {
            throw new ExpectationFailed("Expected status " + status + " but was " + response.statusCode()
                    + ": " + response.body());
        }
        JsonNode body = Json.parseLenient(response.body());
        requireMatch(args.get("match"), body);
        args.path("save").fields().forEachRemaining(e -> {
            JsonNode value = Expectations.at(body, e.getValue().asText());
            if (value == null) {
                throw new ExpectationFailed("Cannot save '" + e.getKey() + "': " + e.getValue().asText()
                        + " is missing from the response");
            }
            vars.put(e.getKey(), value);
        });
    }

    /** Keeps cookies like a browser, which also sends secure cookies to the local machine over plain HTTP. */
    private static CookieManager cookies() {
        CookieStore store = new CookieManager().getCookieStore();
        return new CookieManager(new CookieStore() {
            @Override
            public void add(URI uri, HttpCookie cookie) {
                if (List.of("localhost", "127.0.0.1", "[::1]").contains(uri.getHost())) {
                    cookie.setSecure(false);
                }
                store.add(uri, cookie);
            }

            @Override
            public List<HttpCookie> get(URI uri) {
                return store.get(uri);
            }

            @Override
            public List<HttpCookie> getCookies() {
                return store.getCookies();
            }

            @Override
            public List<URI> getURIs() {
                return store.getURIs();
            }

            @Override
            public boolean remove(URI uri, HttpCookie cookie) {
                return store.remove(uri, cookie);
            }

            @Override
            public boolean removeAll() {
                return store.removeAll();
            }
        }, CookiePolicy.ACCEPT_ORIGINAL_SERVER);
    }

    private void query(JsonNode args) {
        String text = args.get("query").asText();
        int rows = 0;
        JsonNode first = null;
        try {
            if (reading == null) {
                reading = database();
                reading.setReadOnly(true);
            }
            try (PreparedStatement statement = prepare(reading, text, args); ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    if (rows++ == 0) {
                        first = row(result);
                    }
                }
            }
        } catch (SQLException e) {
            throw new ProbeException("SQL failed: " + e.getMessage(), e);
        }
        timeline.add("sql", text + " → " + rows + " row(s) " + (first == null ? "" : first));
        if (args.has("rows") && args.get("rows").asInt() != rows) {
            throw new ExpectationFailed("Expected " + args.get("rows").asInt() + " row(s) but found " + rows);
        }
        if (args.has("match") || !args.has("rows")) {
            if (first == null) {
                throw new ExpectationFailed("The query returned no rows");
            }
            requireMatch(args.get("match"), first);
        }
    }

    private void execute(JsonNode args) {
        String text = args.get("query").asText();
        try {
            if (writing == null) {
                writing = database();
            }
            try (PreparedStatement statement = prepare(writing, text, args)) {
                timeline.add("sql", text + " → " + statement.executeUpdate() + " row(s) changed");
            }
        } catch (SQLException e) {
            throw new ProbeException("SQL failed: " + e.getMessage(), e);
        }
    }

    private Connection database() throws SQLException {
        JsonNode c = config.path("sql");
        return DriverManager.getConnection(c.path("url").asText(), c.path("user").asText(null),
                c.path("password").asText(null));
    }

    private static PreparedStatement prepare(Connection connection, String text, JsonNode args) throws SQLException {
        PreparedStatement statement = connection.prepareStatement(text);
        int index = 1;
        for (JsonNode param : args.path("params")) {
            statement.setObject(index++, param.isNull() ? null
                    : param.isNumber() ? param.decimalValue()
                    : param.isBoolean() ? (Object) param.booleanValue() : param.asText());
        }
        return statement;
    }

    private static JsonNode row(ResultSet result) throws SQLException {
        ObjectNode row = Json.MAPPER.createObjectNode();
        var meta = result.getMetaData();
        for (int i = 1; i <= meta.getColumnCount(); i++) {
            Object value = result.getObject(i);
            String name = meta.getColumnLabel(i);
            if (value == null || value instanceof Number || value instanceof Boolean) {
                row.set(name, Json.MAPPER.valueToTree(value));
            } else {
                row.put(name, result.getString(i));
            }
        }
        return row;
    }

    private static void requireMatch(JsonNode match, JsonNode actual) {
        if (match != null) {
            List<String> problems = Expectations.mismatches(match, actual);
            if (!problems.isEmpty()) {
                throw new ExpectationFailed(String.join("; ", problems));
            }
        }
    }

    /** Without {@code within} a check runs once; with it, the check repeats until it passes or time is up. */
    private static void retry(JsonNode args, Runnable check) {
        long deadline = System.nanoTime() + (args.has("within") ? window(args, "within").toNanos() : 0);
        while (true) {
            try {
                check.run();
                return;
            } catch (ExpectationFailed e) {
                if (System.nanoTime() >= deadline) {
                    throw e;
                }
                sleep(RETRY_MILLIS);
            }
        }
    }

    private static Duration window(JsonNode args, String key) {
        return args.has(key) ? Durations.parse(args.get(key).asText()) : DEFAULT_WINDOW;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ProbeException("Interrupted");
        }
    }

    @Override
    public void close() {
        try {
            network.close();
        } finally {
            mqtt.close();
            kafka.close();
            serial.close();
            for (Connection connection : new Connection[] {reading, writing}) {
                try {
                    if (connection != null) {
                        connection.close();
                    }
                } catch (SQLException e) {
                    // Nothing left to release.
                }
            }
        }
    }
}
