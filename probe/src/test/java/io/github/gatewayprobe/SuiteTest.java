package io.github.gatewayprobe;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SuiteTest {
    @TempDir
    Path dir;

    private Suite load(String steps) throws Exception {
        Files.writeString(dir.resolve("gatewayprobe.yaml"), "mqtt: {url: 'mqtt://localhost'}");
        Files.writeString(dir.resolve("a.yaml"), """
                scenarios:
                  - name: s
                    tags: [smoke]
                    data: [{x: 1}, {x: 2}]
                    steps: [%s]
                """.formatted(steps));
        return Suite.load(dir);
    }

    @Test
    void makesOneScenarioPerDataRow() throws Exception {
        Suite suite = load("{mqtt.publish: {topic: t, payload: '${x}'}}");
        assertEquals(List.of("s [x: 1]", "s [x: 2]"), suite.scenarios().stream().map(s -> s.name()).toList());
        assertEquals(2, suite.withTags(List.of("smoke")).scenarios().size());
        assertTrue(suite.withTags(List.of("other")).scenarios().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "{mqtt.send: {topic: t}}",
        "{mqtt.publish: {topic: t}}",
        "{mqtt.expect: {topic: t, whitin: 5s}}",
        "{mqtt.expect: {topic: t, within: 5 sec}}",
        "{mqtt.expect: {topic: t, match: {a: {bigger: 1}}}}",
        "{mqtt.expect: {topic: t, sequence: [a]}}",
        "{mqtt.expect: {topic: t, sequence: [a, b], count: 2}}",
        "{mqtt.publish: {topic: t, payload: a, clients: 2, as: d}}",
        "{device.connect: {id: d, will: {payload: x}}}",
        "{net.cut: {proxy: p}}",
        "{sql.expect: {query: select 1}}",
        "{wait: soon}",
        ""
    })
    void rejectsMistakesBeforeRunning(String steps) {
        assertThrows(ProbeException.class, () -> load(steps));
    }
}
