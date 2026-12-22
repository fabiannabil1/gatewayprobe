package io.github.gatewayprobe.junit;

import io.github.gatewayprobe.Reports;
import io.github.gatewayprobe.Runner;
import io.github.gatewayprobe.Runner.Status;
import io.github.gatewayprobe.Suite;
import java.nio.file.Path;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;

/** Runs scenario files as JUnit tests; return the stream from a {@code @TestFactory} method. */
public final class ProbeTests {
    private ProbeTests() {}

    public static Stream<DynamicTest> from(Path path) {
        Suite suite = Suite.load(path);
        Runner runner = new Runner(suite);
        return suite.scenarios().stream().map(scenario -> DynamicTest.dynamicTest(scenario.toString(), () -> {
            Runner.Result result = runner.run(scenario);
            if (result.status() != Status.PASSED) {
                throw new AssertionError(result.message() + "\n\n" + Reports.timeline(result));
            }
        }));
    }
}
