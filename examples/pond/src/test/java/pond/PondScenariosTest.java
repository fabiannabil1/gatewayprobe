package pond;

import io.github.gatewayprobe.junit.ProbeTests;
import java.nio.file.Path;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

class PondScenariosTest {
    @TestFactory
    Stream<DynamicTest> scenarios() {
        return ProbeTests.from(Path.of("scenarios"));
    }
}
