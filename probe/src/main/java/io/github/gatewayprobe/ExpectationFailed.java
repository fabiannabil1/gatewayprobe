package io.github.gatewayprobe;

/** The system under test did not do what a step expected. */
public class ExpectationFailed extends RuntimeException {
    public ExpectationFailed(String message) {
        super(message);
    }
}
