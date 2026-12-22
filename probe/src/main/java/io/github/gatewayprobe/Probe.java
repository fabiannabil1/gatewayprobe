package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Runs single steps from Java, for tests that also drive something else, such as a browser with Playwright.
 *
 * <pre>{@code
 * try (Probe probe = Probe.open(Path.of("gatewayprobe.yaml"))) {
 *     probe.listen("mqtt.expect", "lamp/1/set");
 *     probe.note("click Lamp 1");
 *     page.getByText("Lamp 1").click();
 *     probe.run("mqtt.expect", Map.of("topic", "lamp/1/set", "match", "ON"));
 * }
 * }</pre>
 */
public final class Probe implements AutoCloseable {
    private final JsonNode config;
    private final Timeline timeline = new Timeline();
    private final Runner.Outcome outcome = new Runner.Outcome(timeline);
    private final Session session;

    private Probe(JsonNode config) {
        this.config = config;
        this.session = new Session(config, timeline, Map.of());
    }

    /** Opens the connections described in a {@value Suite#CONFIG_FILE} file. */
    public static Probe open(Path configFile) {
        return new Probe(Suite.readConfig(configFile));
    }

    /** Starts recording a topic. Call it before the action that causes the messages. */
    public Probe listen(String action, String topic) {
        session.listen(List.of(Suite.step(action, Map.of("topic", topic), config)));
        return this;
    }

    /** Runs one step with the same arguments as in YAML. Throws when the step does not succeed. */
    public Probe run(String action, Object args) {
        RuntimeException[] problem = new RuntimeException[1];
        outcome.of(() -> {
            try {
                session.run(Suite.step(action, args, config));
            } catch (RuntimeException e) {
                problem[0] = e;
                throw e;
            }
        });
        if (problem[0] != null) {
            throw problem[0];
        }
        return this;
    }

    /** Puts something the test did elsewhere, such as a click, on the timeline. */
    public Probe note(String text) {
        timeline.add("test", text);
        return this;
    }

    /** What happened so far, for {@link Reports#write}. */
    public Runner.Result result(String suite, String name) {
        return new Runner.Result(new Suite.Scenario(suite, name, Set.of(), Map.of(), List.of()), outcome.status,
                outcome.message, timeline.elapsed(), timeline.events());
    }

    @Override
    public void close() {
        session.close();
    }
}
