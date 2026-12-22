package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.gatewayprobe.Suite.Scenario;
import io.github.gatewayprobe.Suite.Step;
import java.io.IOException;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

/** Runs scenarios one at a time, each with fresh connections. */
public final class Runner {
    public enum Status { PASSED, FAILED, ERROR }

    /** FAILED means an expectation was not met; ERROR means the scenario could not be carried out. */
    public record Result(Scenario scenario, Status status, String message, long millis, List<Timeline.Event> timeline) {}

    private static final Duration DEFAULT_WINDOW = Duration.ofSeconds(5);
    private static final long RETRY_MILLIS = 100;

    private final JsonNode config;
    // HTTP/1.1 only: by default Java asks plain HTTP servers to upgrade to HTTP/2, and some, such as Next.js, never reply.
    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(10)).build();

    public Runner(Suite suite) {
        this.config = suite.config();
    }

    public Result run(Scenario scenario) {
        Timeline timeline = new Timeline();
        Status status = Status.PASSED;
        String message = "";
        long millis;
        try (Execution execution = new Execution(scenario, timeline)) {
            try {
                execution.run();
            } catch (ExpectationFailed e) {
                status = Status.FAILED;
                message = e.getMessage();
            } catch (RuntimeException e) {
                status = Status.ERROR;
                message = e instanceof ProbeException ? e.getMessage() : e.toString();
            }
            // Before closing: disconnecting takes a while and is not part of the scenario.
            if (status != Status.PASSED) {
                timeline.add(status.name().toLowerCase(java.util.Locale.ROOT), message);
            }
            millis = timeline.elapsed();
        }
        return new Result(scenario, status, message, millis, timeline.events());
    }

    private final class Execution implements AutoCloseable {
        private final Scenario scenario;
        private final Timeline timeline;
        private final Map<String, JsonNode> vars = new HashMap<>();
        private final MqttLink mqtt;
        private final KafkaLink kafka;
        private Connection sql;

        Execution(Scenario scenario, Timeline timeline) {
            this.scenario = scenario;
            this.timeline = timeline;
            this.mqtt = new MqttLink(config.path("mqtt"), timeline);
            this.kafka = new KafkaLink(config.path("kafka"), timeline);
        }

        void run() {
            vars.put("runId", JsonNodeFactory.instance.textNode(UUID.randomUUID().toString().substring(0, 8)));
            scenario.vars().forEach((name, value) -> vars.put(name, Templates.expand(value, vars)));
            subscribeAll();
            int number = 0;
            for (Step step : scenario.steps()) {
                number++;
                timeline.add("step", number + ". " + step.action());
                try {
                    run(step);
                } catch (ExpectationFailed e) {
                    throw new ExpectationFailed("Step " + number + " (" + step.action() + "): " + e.getMessage());
                } catch (ProbeException e) {
                    throw new ProbeException("Step " + number + " (" + step.action() + "): " + e.getMessage(), e);
                }
            }
        }

        /** Listens before the first step, so a fast system cannot answer before the expectation is reached. */
        private void subscribeAll() {
            for (Step step : scenario.steps()) {
                if (step.action().startsWith("mqtt.expect")) {
                    mqtt.subscribe(topic(step), step.args().path("retained").asBoolean());
                } else if (step.action().startsWith("kafka.expect")) {
                    kafka.subscribe(topic(step));
                }
            }
        }

        private String topic(Step step) {
            return Templates.expand(step.args().get("topic"), vars).asText();
        }

        private void run(Step step) {
            if (step.action().equals("mqtt.publish")) {
                publishMqtt(step.args());
                return;
            }
            JsonNode args = Templates.expand(step.args(), vars);
            switch (step.action()) {
                case "mqtt.expect" -> expect(mqttRecorder(args), args);
                case "mqtt.expectNone" -> mqttRecorder(args).expectExactly(0, args.get("match"), window(args, "during"));
                case "kafka.publish" -> kafka.publish(args.get("topic").asText(),
                        args.hasNonNull("key") ? args.get("key").asText() : null, Json.toPayload(args.get("payload")));
                case "kafka.expect" -> expect(kafka.recorder(args.get("topic").asText()), args);
                case "kafka.expectNone" -> kafka.recorder(args.get("topic").asText())
                        .expectExactly(0, args.get("match"), window(args, "during"));
                case "http.request" -> retry(args, () -> request(args));
                case "sql.expect" -> retry(args, () -> query(args));
                case "wait" -> sleep(Durations.parse(args.asText()).toMillis());
                default -> throw new ProbeException("Unknown action " + step.action());
            }
        }

        private Recorder mqttRecorder(JsonNode args) {
            Recorder recorder = mqtt.recorder(args.get("topic").asText(), args.path("retained").asBoolean());
            if (recorder == null) {
                throw new ProbeException("Topic '" + args.get("topic").asText()
                        + "' changed after the scenario started; expected topics cannot use saved variables");
            }
            return recorder;
        }

        private void expect(Recorder recorder, JsonNode args) {
            if (recorder == null) {
                throw new ProbeException("Expected topics cannot use variables saved during the scenario");
            }
            if (args.has("count")) {
                recorder.expectExactly(args.get("count").asInt(), args.get("match"), window(args, "within"));
            } else {
                recorder.expectSome(args.get("match"), window(args, "within"));
            }
        }

        /** Expands templates for every repetition, so <code>${i}</code> and <code>${uuid}</code> differ each time. */
        private void publishMqtt(JsonNode raw) {
            int repeat = raw.has("repeat") ? Templates.expand(raw.get("repeat"), vars).asInt() : 1;
            long interval = raw.has("interval") ? Durations.parse(raw.get("interval").asText()).toMillis() : 0;
            for (int i = 1; i <= repeat; i++) {
                Map<String, JsonNode> local = new HashMap<>(vars);
                local.put("i", JsonNodeFactory.instance.numberNode(i));
                JsonNode args = Templates.expand(raw, local);
                mqtt.publish(args.get("topic").asText(), Json.toPayload(args.get("payload")),
                        args.path("qos").asInt(1), args.path("retain").asBoolean());
                if (i < repeat) {
                    sleep(interval);
                }
            }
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

        private void query(JsonNode args) {
            String text = args.get("query").asText();
            int rows = 0;
            JsonNode first = null;
            try {
                if (sql == null) {
                    JsonNode c = config.path("sql");
                    sql = DriverManager.getConnection(c.path("url").asText(),
                            c.path("user").asText(null), c.path("password").asText(null));
                    sql.setReadOnly(true);
                }
                try (PreparedStatement statement = sql.prepareStatement(text)) {
                    int index = 1;
                    for (JsonNode param : args.path("params")) {
                        statement.setObject(index++, param.isNull() ? null
                                : param.isNumber() ? param.decimalValue()
                                : param.isBoolean() ? (Object) param.booleanValue() : param.asText());
                    }
                    try (ResultSet result = statement.executeQuery()) {
                        while (result.next()) {
                            if (rows++ == 0) {
                                first = row(result);
                            }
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

        private JsonNode row(ResultSet result) throws SQLException {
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

        private void requireMatch(JsonNode match, JsonNode actual) {
            if (match != null) {
                List<String> problems = Expectations.mismatches(match, actual);
                if (!problems.isEmpty()) {
                    throw new ExpectationFailed(String.join("; ", problems));
                }
            }
        }

        /** Without {@code within} a check runs once; with it, the check repeats until it passes or time is up. */
        private void retry(JsonNode args, Runnable check) {
            long deadline = System.nanoTime()
                    + (args.has("within") ? window(args, "within").toNanos() : 0);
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

        private Duration window(JsonNode args, String key) {
            return args.has(key) ? Durations.parse(args.get(key).asText()) : DEFAULT_WINDOW;
        }

        private void sleep(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ProbeException("Interrupted");
            }
        }

        @Override
        public void close() {
            mqtt.close();
            kafka.close();
            if (sql != null) {
                try {
                    sql.close();
                } catch (SQLException e) {
                    // Nothing left to release.
                }
            }
        }
    }

    /** Runs every scenario in order and reports each result as soon as it is known. */
    public List<Result> runAll(List<Scenario> scenarios, Consumer<Result> onResult) {
        return scenarios.stream().map(this::run).peek(onResult).toList();
    }
}
