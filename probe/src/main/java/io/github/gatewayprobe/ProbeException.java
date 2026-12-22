package io.github.gatewayprobe;

/** The suite, its configuration or a connection is unusable. Distinct from an expectation that was not met. */
public class ProbeException extends RuntimeException {
    public ProbeException(String message) {
        super(message);
    }

    public ProbeException(String message, Throwable cause) {
        super(message, cause);
    }
}
