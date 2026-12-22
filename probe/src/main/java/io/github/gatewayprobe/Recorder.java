package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** Collects messages from one MQTT filter or Kafka topic and lets a step wait for matches. */
final class Recorder {
    record Message(String topic, String text, JsonNode json) {}

    private final List<Message> messages = new ArrayList<>();
    private RuntimeException failure;

    synchronized void add(String topic, String text) {
        messages.add(new Message(topic, text, Json.parseLenient(text)));
        notifyAll();
    }

    synchronized void fail(RuntimeException e) {
        failure = e;
        notifyAll();
    }

    /** Waits until at least one message matches. */
    synchronized void expectSome(JsonNode match, Duration within) {
        long deadline = System.nanoTime() + within.toNanos();
        while (matching(match) == 0) {
            if (!waitUntil(deadline)) {
                throw new ExpectationFailed("No matching message within " + within.toMillis() + " ms. " + seen(match));
            }
        }
    }

    /** Observes for the whole window, then requires exactly {@code count} matches since the scenario started. */
    synchronized void expectExactly(int count, JsonNode match, Duration window) {
        long deadline = System.nanoTime() + window.toNanos();
        while (matching(match) <= count && waitUntil(deadline)) {
            // Keep listening: an extra message may still arrive.
        }
        int found = matching(match);
        if (found != count) {
            throw new ExpectationFailed("Expected exactly " + count + " matching message(s) but saw " + found
                    + ". " + seen(match));
        }
    }

    private int matching(JsonNode match) {
        if (failure != null) {
            throw failure;
        }
        return (int) messages.stream()
                .filter(m -> match == null || Expectations.mismatches(match, m.json()).isEmpty())
                .count();
    }

    private boolean waitUntil(long deadline) {
        long left = (deadline - System.nanoTime()) / 1_000_000;
        if (left <= 0) {
            return false;
        }
        try {
            wait(left);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ProbeException("Interrupted while waiting for messages");
        }
        return true;
    }

    private String seen(JsonNode match) {
        if (messages.isEmpty()) {
            return "Nothing was received.";
        }
        StringBuilder out = new StringBuilder("Received " + messages.size() + ", latest:");
        for (Message m : messages.subList(Math.max(0, messages.size() - 3), messages.size())) {
            List<String> why = match == null ? List.of() : Expectations.mismatches(match, m.json());
            out.append("\n  ").append(m.topic()).append(' ').append(m.text())
                    .append(why.isEmpty() ? " (matches)" : "\n    " + String.join("; ", why));
        }
        return out.toString();
    }
}
