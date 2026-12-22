package io.github.gatewayprobe;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.api.Test;

class EngineTest {
    private static JsonNode yaml(String text) throws Exception {
        return Json.YAML.readTree(text);
    }

    @Test
    void templatesKeepTypesAndRejectUnknownNames() throws Exception {
        Map<String, JsonNode> vars = Map.of("x", yaml("4.5"));
        assertEquals("{\"a\":4.5,\"b\":\"x=4.5\"}",
                Templates.expand(yaml("{a: '${x}', b: 'x=${x}'}"), vars).toString());
        assertEquals("d", Templates.expand(yaml("'${env.SURELY_NOT_SET_1:-d}'"), vars).asText());
        assertTrue(Instant.parse(Templates.expand(yaml("'${now-1h}'"), vars).asText())
                .isBefore(Instant.now().minusSeconds(3500)));
        JsonNode typo = yaml("'${y}'");
        assertThrows(ProbeException.class, () -> Templates.expand(typo, vars));
    }

    @Test
    void waitsForLateMessage() throws Exception {
        Recorder recorder = new Recorder();
        CompletableFuture.delayedExecutor(100, TimeUnit.MILLISECONDS).execute(() -> recorder.add("t", "{\"a\":1}"));
        JsonNode match = yaml("{a: 1}");
        assertDoesNotThrow(() -> recorder.expectSome(match, Duration.ofSeconds(5), false));
    }

    @Test
    void exactCountCatchesLateDuplicate() {
        Recorder recorder = new Recorder();
        recorder.add("t", "1");
        CompletableFuture.delayedExecutor(100, TimeUnit.MILLISECONDS).execute(() -> recorder.add("t", "1"));
        assertThrows(ExpectationFailed.class, () -> recorder.expectExactly(1, null, Duration.ofSeconds(5), false));
    }

    @Test
    void failureExplainsNearMisses() throws Exception {
        Recorder recorder = new Recorder();
        recorder.add("t", "{\"a\":2}");
        JsonNode match = yaml("{a: 1}");
        var e = assertThrows(ExpectationFailed.class, () -> recorder.expectSome(match, Duration.ofMillis(20), false));
        assertTrue(e.getMessage().contains("a: expected 1 but was 2"), e.getMessage());
    }

    @Test
    void junitReportStaysValidXmlWithHostilePayloads() throws Exception {
        var scenario = new Suite.Scenario("s<1>", "\"n\" & \u0001", Set.of(), Map.of(), List.of());
        var result = new Runner.Result(scenario, Runner.Status.FAILED, "<bad>&\u0000", 5,
                List.of(new Timeline.Event(1, "mqtt ←", "]]>\u0007")));
        byte[] xml = Reports.junit(List.of(result)).getBytes(StandardCharsets.UTF_8);
        var doc = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(new ByteArrayInputStream(xml));
        assertEquals(1, doc.getElementsByTagName("failure").getLength());
    }

    @Test
    void htmlReportEscapesPayloads() {
        var scenario = new Suite.Scenario("s", "<script>alert(1)</script>", Set.of(), Map.of(), List.of());
        var events = List.of(new Timeline.Event(1, "step", "1. mqtt.publish"),
                new Timeline.Event(1, "mqtt →", "\"><img src=x onerror=alert(1)>"));
        String html = HtmlReport.render(List.of(
                new Runner.Result(scenario, Runner.Status.FAILED, "<b>bad</b>", 1, events)));
        assertTrue(html.contains("1 of 1 scenarios failed"));
        assertEquals(-1, html.indexOf("<script>alert"));
        assertEquals(-1, html.indexOf("<img"));
        assertEquals(-1, html.indexOf("<b>bad"));
    }

    @Test
    void axisHasAtMostSixIntervals() {
        assertEquals(1, HtmlReport.tickInterval(1));
        assertEquals(200, HtmlReport.tickInterval(1000));
        assertEquals(1000, HtmlReport.tickInterval(5900));
    }

    @Test
    void guideAndSchemaCoverEveryActionAndOperator() {
        String guide = Json.resource("guide.md");
        String schema = Schema.build().toString();
        Suite.ACTIONS.forEach((name, action) -> {
            String row = guide.lines().filter(l -> l.startsWith("| `" + name + "` |")).findFirst().orElseThrow();
            action.all().forEach(arg -> assertTrue(row.contains(arg), name + " " + arg));
            assertTrue(schema.contains("\"" + name + "\""), name);
        });
        Expectations.OPERATORS.forEach(op -> assertTrue(guide.contains("`" + op + "`"), op));
    }

    @Test
    void jsonKeepsTimelinesOnlyForProblems() {
        var scenario = new Suite.Scenario("s", "n", Set.of(), Map.of(), List.of());
        var events = List.of(new Timeline.Event(1, "mqtt →", "x"));
        var json = Reports.json(List.of(new Runner.Result(scenario, Runner.Status.PASSED, "", 1, events),
                new Runner.Result(scenario, Runner.Status.FAILED, "bad", 1, events)), false);
        assertEquals(false, json.at("/scenarios/0").has("timeline"));
        assertEquals("sent", json.at("/scenarios/1/timeline/0/direction").asText());
        assertEquals("bad", json.at("/scenarios/1/message").asText());
    }

    @Test
    void httpRequestsDoNotAskForAnUpgrade(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(exchange.getRequestHeaders().containsKey("Upgrade") ? 500 : 200, -1);
            exchange.close();
        });
        server.start();
        try {
            java.nio.file.Files.writeString(dir.resolve("gatewayprobe.yaml"),
                    "http: {baseUrl: 'http://127.0.0.1:" + server.getAddress().getPort() + "'}");
            java.nio.file.Files.writeString(dir.resolve("a.yaml"),
                    "scenarios: [{name: n, steps: [{http.request: {path: /}}]}]");
            Suite suite = Suite.load(dir);
            var result = new Runner(suite).run(suite.scenarios().get(0));
            assertEquals(Runner.Status.PASSED, result.status(), result.message());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sequenceNeedsTheGivenOrder() throws Exception {
        Recorder recorder = new Recorder();
        for (String text : List.of("ON", "PING", "OFF")) {
            recorder.add("t", text);
        }
        assertDoesNotThrow(() -> recorder.expectSequence(yaml("[ON, OFF]"), Duration.ofMillis(20), false));
        var e = assertThrows(ExpectationFailed.class,
                () -> recorder.expectSequence(yaml("[OFF, ON]"), Duration.ofMillis(20), false));
        assertTrue(e.getMessage().contains("Only 1 of 2"), e.getMessage());
    }

    @Test
    void freshIgnoresMessagesBeforeTheMark() {
        Recorder recorder = new Recorder();
        recorder.add("t", "ON");
        recorder.mark();
        assertThrows(ExpectationFailed.class, () -> recorder.expectSome(null, Duration.ofMillis(20), true));
        recorder.add("t", "ON");
        assertDoesNotThrow(() -> recorder.expectExactly(1, null, Duration.ofMillis(20), true));
    }

    private interface Check {
        void with(java.nio.file.Path dir, List<String> requests) throws Exception;
    }

    /** A server that sets a secure cookie on /login and answers 200 on / only when the cookie comes back. */
    private static void withServer(java.nio.file.Path dir, Check check) throws Exception {
        List<String> requests = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            requests.add(path);
            boolean known = String.valueOf(exchange.getRequestHeaders().getFirst("Cookie")).contains("s=1");
            if (path.equals("/login")) {
                exchange.getResponseHeaders().set("Set-Cookie", "s=1; Path=/; Secure; HttpOnly");
            }
            exchange.sendResponseHeaders(path.equals("/") && !known ? 401 : 200, -1);
            exchange.close();
        });
        server.start();
        try {
            java.nio.file.Files.writeString(dir.resolve("gatewayprobe.yaml"),
                    "http: {baseUrl: 'http://127.0.0.1:" + server.getAddress().getPort() + "'}");
            check.with(dir, requests);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void cookiesLastForOneScenarioAndCleanupAlwaysRuns(@org.junit.jupiter.api.io.TempDir java.nio.file.Path temp)
            throws Exception {
        withServer(temp, (dir, requests) -> {
            java.nio.file.Files.writeString(dir.resolve("a.yaml"), """
                    before: [&login {http.request: {path: /login}}]
                    after: [{http.request: {path: /all-done}}]
                    scenarios:
                      - {name: cookie, steps: [{http.request: {path: /}}]}
                      - name: fails
                        steps: [{http.request: {path: /, status: 500}}, {http.request: {path: /never}}]
                        after: [{http.request: {path: /broken, status: 418}}, {http.request: {path: /own}}]
                    """);
            Suite suite = Suite.load(dir);
            Runner runner = new Runner(suite);
            assertEquals(Runner.Status.PASSED, runner.run(suite.scenarios().get(0)).status());
            requests.clear();
            var failed = runner.run(suite.scenarios().get(1));
            assertEquals(Runner.Status.FAILED, failed.status());
            assertTrue(failed.message().startsWith("Step 2"), failed.message());
            assertEquals(List.of("/login", "/", "/broken", "/own", "/all-done"), requests);
        });
    }

    @Test
    void javaApiRunsStepsAndReports(@org.junit.jupiter.api.io.TempDir java.nio.file.Path temp) throws Exception {
        withServer(temp, (dir, requests) -> {
            try (Probe probe = Probe.open(dir.resolve("gatewayprobe.yaml"))) {
                probe.note("click Login").run("http.request", Map.of("path", "/login"));
                assertEquals(Runner.Status.PASSED, probe.result("ui", "login").status());
                assertThrows(ExpectationFailed.class,
                        () -> probe.run("http.request", Map.of("path", "/", "status", 404)));
                var result = probe.result("ui", "login");
                assertEquals(Runner.Status.FAILED, result.status());
                assertTrue(HtmlReport.render(List.of(result)).contains("click Login"));
                assertThrows(ProbeException.class, () -> probe.run("mqtt.publish", Map.of("topic", "t")));
            }
        });
    }
}
