package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.gatewayprobe.Runner.Result;
import io.github.gatewayprobe.Runner.Status;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;

/** Writes {@code junit.xml} for CI, {@code results.json} for scripts and AI agents, and {@code report.html} for people. */
public final class Reports {
    private Reports() {}

    public static void write(Path dir, List<Result> results) {
        try {
            Files.createDirectories(dir);
            Files.writeString(dir.resolve("junit.xml"), junit(results));
            Files.writeString(dir.resolve("results.json"), json(results, true).toPrettyString());
            Files.writeString(dir.resolve("report.html"), HtmlReport.render(results));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot write reports to " + dir, e);
        }
    }

    /** Without {@code full}, passed scenarios have no timeline, which keeps the output short. */
    static ObjectNode json(List<Result> results, boolean full) {
        ObjectNode root = Json.MAPPER.createObjectNode();
        root.putObject("summary").put("total", results.size()).put("passed", count(results, Status.PASSED))
                .put("failed", count(results, Status.FAILED)).put("errors", count(results, Status.ERROR));
        ArrayNode scenarios = root.putArray("scenarios");
        for (Result r : results) {
            ObjectNode node = scenarios.addObject().put("suite", r.scenario().suite())
                    .put("name", r.scenario().name()).put("status", r.status().name()).put("millis", r.millis());
            if (r.status() != Status.PASSED) {
                node.put("message", r.message());
            }
            if (full || r.status() != Status.PASSED) {
                ArrayNode timeline = node.putArray("timeline");
                for (Timeline.Event e : r.timeline()) {
                    ObjectNode event = timeline.addObject().put("millis", e.millis()).put("system", e.system());
                    if (!e.direction().isEmpty()) {
                        event.put("direction", e.direction());
                    }
                    event.put("text", e.text());
                }
            }
        }
        return root;
    }

    static String junit(List<Result> results) {
        StringBuilder out = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
        out.append(String.format(Locale.ROOT,
                "<testsuite name=\"gatewayprobe\" tests=\"%d\" failures=\"%d\" errors=\"%d\" time=\"%.3f\">\n",
                results.size(), count(results, Status.FAILED), count(results, Status.ERROR),
                results.stream().mapToLong(Result::millis).sum() / 1000.0));
        for (Result r : results) {
            out.append(String.format(Locale.ROOT, "  <testcase classname=\"%s\" name=\"%s\" time=\"%.3f\">",
                    escape(r.scenario().suite()), escape(r.scenario().name()), r.millis() / 1000.0));
            if (r.status() != Status.PASSED) {
                String tag = r.status() == Status.FAILED ? "failure" : "error";
                out.append("\n    <").append(tag).append(" message=\"").append(escape(r.message().lines().findFirst()
                        .orElse(""))).append("\">").append(escape(r.message() + "\n\n" + timeline(r)))
                        .append("</").append(tag).append(">\n  ");
            }
            out.append("</testcase>\n");
        }
        return out.append("</testsuite>\n").toString();
    }

    public static String summary(List<Result> results) {
        return results.size() + " scenarios: " + count(results, Status.PASSED) + " passed, "
                + count(results, Status.FAILED) + " failed, " + count(results, Status.ERROR) + " errors";
    }

    public static String timeline(Result result) {
        StringBuilder out = new StringBuilder();
        for (Timeline.Event e : result.timeline()) {
            out.append(String.format(Locale.ROOT, "%7d ms  %-8s %s%n", e.millis(), e.source(), e.text()));
        }
        return out.toString();
    }

    static long count(List<Result> results, Status status) {
        return results.stream().filter(r -> r.status() == status).count();
    }

    /** Escapes markup and drops control characters, which are not allowed in XML even when escaped. */
    static String escape(String text) {
        return text.replaceAll("[\\x00-\\x08\\x0B\\x0C\\x0E-\\x1F\\uFFFE\\uFFFF]", "\uFFFD")
                .replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
    }
}
