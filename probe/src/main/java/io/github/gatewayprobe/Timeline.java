package io.github.gatewayprobe;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** Everything one scenario sent and observed, on a single clock. Thread safe. */
public final class Timeline {
    private static final int MAX_TEXT = 500;

    /** One observation, {@code millis} after the scenario started. */
    public record Event(long millis, String source, String text) {
        /** {@code mqtt}, {@code kafka}, {@code sql}, {@code http}, {@code step}, {@code failed} or {@code error}. */
        String system() {
            return source.split(" ")[0];
        }

        /** {@code sent}, {@code received}, or empty when a direction does not apply. */
        String direction() {
            return source.endsWith("→") ? "sent" : source.endsWith("←") ? "received" : "";
        }
    }

    private final long start = System.nanoTime();
    private final List<Event> events = new ArrayList<>();

    long elapsed() {
        return (System.nanoTime() - start) / 1_000_000;
    }

    synchronized void add(String source, String text) {
        String shown = text.length() > MAX_TEXT ? text.substring(0, MAX_TEXT) + "…" : text;
        events.add(new Event(elapsed(), source, shown));
    }

    public synchronized List<Event> events() {
        return events.stream().sorted(Comparator.comparingLong(Event::millis)).toList();
    }
}
