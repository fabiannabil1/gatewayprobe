package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** Collects messages from one MQTT filter, Kafka topic or serial port and lets a step wait for matches. */
final class Recorder {
    record Message(String topic, String text, JsonNode json) {}

    private final List<Message> messages = new ArrayList<>();
    private RuntimeException failure;
    private int mark;

    synchronized void add(String topic, String text) {
        messages.add(new Message(topic, text, Json.parseLenient(text)));
        notifyAll();
    }

    synchronized void fail(RuntimeException e) {
        failure = e;
        notifyAll();
    }

    /** Remembers the current position for steps that only accept {@code fresh} messages. */
    synchronized void mark() {
        mark = messages.size();
    }

    /** Waits until at least one message matches. */
    synchronized void expectSome(JsonNode match, Duration within, boolean fresh) {
        long deadline = System.nanoTime() + within.toNanos();
        while (matching(match, fresh) == 0) {
            if (!waitUntil(deadline)) {
                throw new ExpectationFailed("No matching message within " + within.toMillis() + " ms. "
                        + seen(match, fresh));
            }
        }
    }

    /** Observes for the whole window, then requires exactly {@code count} matches. */
    synchronized void expectExactly(int count, JsonNode match, Duration window, boolean fresh) {
        long deadline = System.nanoTime() + window.toNanos();
        while (matching(match, fresh) <= count && waitUntil(deadline)) {
            // Keep listening: an extra message may still arrive.
        }
        int found = matching(match, fresh);
        if (found != count) {
            throw new ExpectationFailed("Expected exactly " + count + " matching message(s) but saw " + found
                    + ". " + seen(match, fresh));
        }
    }

    /** Waits until the matches arrived in the given order. Other messages may come in between. */
    synchronized void expectSequence(JsonNode sequence, Duration within, boolean fresh) {
        long deadline = System.nanoTime() + within.toNanos();
        while (true) {
            int found = inOrder(sequence, fresh);
            if (found == sequence.size()) {
                return;
            }
            if (!waitUntil(deadline)) {
                throw new ExpectationFailed("Only " + found + " of " + sequence.size()
                        + " messages arrived in order within " + within.toMillis() + " ms. Missing number "
                        + (found + 1) + ": " + sequence.get(found) + ". " + seen(sequence.get(found), fresh));
            }
        }
    }

    private int inOrder(JsonNode sequence, boolean fresh) {
        int found = 0;
        for (Message m : visible(fresh)) {
            if (found < sequence.size() && matches(sequence.get(found), m)) {
                found++;
            }
        }
        return found;
    }

    private int matching(JsonNode match, boolean fresh) {
        return (int) visible(fresh).stream().filter(m -> matches(match, m)).count();
    }

    private static boolean matches(JsonNode match, Message m) {
        return match == null || Expectations.mismatches(match, m.json()).isEmpty();
    }

    private List<Message> visible(boolean fresh) {
        if (failure != null) {
            throw failure;
        }
        return fresh ? messages.subList(mark, messages.size()) : messages;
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

    private String seen(JsonNode match, boolean fresh) {
        List<Message> all = visible(fresh);
        if (all.isEmpty()) {
            return "Nothing was received.";
        }
        StringBuilder out = new StringBuilder("Received " + all.size() + ", latest:");
        for (Message m : all.subList(Math.max(0, all.size() - 3), all.size())) {
            List<String> why = match == null ? List.of() : Expectations.mismatches(match, m.json());
            out.append("\n  ").append(m.topic()).append(' ').append(m.text())
                    .append(why.isEmpty() ? " (matches)" : "\n    " + String.join("; ", why));
        }
        return out.toString();
    }
}
