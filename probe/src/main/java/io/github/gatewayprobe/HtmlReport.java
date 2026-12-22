package io.github.gatewayprobe;

import static io.github.gatewayprobe.Reports.escape;

import io.github.gatewayprobe.Runner.Result;
import io.github.gatewayprobe.Runner.Status;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;

/** A single self-contained page: one row per scenario, opening to a trace of its messages and the full log. */
final class HtmlReport {
    private static final Map<String, String> LANES = new LinkedHashMap<>();

    static {
        LANES.put("test", "Test");
        LANES.put("network", "Network");
        LANES.put("device", "Device");
        LANES.put("serial", "Serial");
        LANES.put("mqtt", "MQTT");
        LANES.put("kafka", "Kafka");
        LANES.put("sql", "SQL");
        LANES.put("http", "HTTP");
    }

    private HtmlReport() {}

    static String render(List<Result> results) {
        StringBuilder out = new StringBuilder("<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\">"
                + "<meta name=\"viewport\" content=\"width=device-width\"><title>").append(headline(results))
                .append("</title><style>\n").append(Json.resource("report.css")).append("</style></head><body><main><h1>")
                .append(headline(results)).append("</h1><p class=\"meta\">gatewayprobe ran for ")
                .append(seconds(results.stream().mapToLong(Result::millis).sum())).append("</p>");
        out.append("<div class=\"tally\" aria-hidden=\"true\">");
        results.forEach(r -> out.append("<i class=\"").append(r.status()).append("\" data-tip=\"")
                .append(escape(r.scenario().toString())).append("\"></i>"));
        out.append("</div><div class=\"filters\">");
        filter(out, "", "All", results.size(), true);
        filter(out, "FAILED", "Failed", Reports.count(results, Status.FAILED), false);
        filter(out, "ERROR", "Errors", Reports.count(results, Status.ERROR), false);
        filter(out, "PASSED", "Passed", Reports.count(results, Status.PASSED), false);
        out.append("</div>");
        results.stream().collect(Collectors.groupingBy(r -> r.scenario().suite(), LinkedHashMap::new,
                Collectors.toList())).forEach((suite, members) -> {
                    out.append("<section><h2>").append(escape(suite)).append("</h2><div class=\"suite\">");
                    members.forEach(r -> scenario(out, r));
                    out.append("</div></section>");
                });
        return out.append("</main><div id=\"tip\" hidden></div><script>\n").append(Json.resource("report.js"))
                .append("</script></body></html>\n").toString();
    }

    private static String headline(List<Result> results) {
        long failed = Reports.count(results, Status.FAILED);
        long errors = Reports.count(results, Status.ERROR);
        if (failed + errors == 0) {
            return results.size() == 1 ? "The scenario passed" : "All " + results.size() + " scenarios passed";
        }
        String text = failed > 0 ? failed + " of " + results.size() + " scenarios failed" : "";
        return errors == 0 ? text : (failed > 0 ? text + ", " + errors : errors + " of " + results.size()
                + " scenarios") + " could not run";
    }

    private static void filter(StringBuilder out, String value, String label, long count, boolean pressed) {
        if (count > 0) {
            out.append("<button value=\"").append(value).append("\" aria-pressed=\"").append(pressed).append("\">")
                    .append(label).append(' ').append(count).append("</button>");
        }
    }

    private static void scenario(StringBuilder out, Result r) {
        String status = switch (r.status()) {
            case PASSED -> "Passed";
            case FAILED -> "Failed";
            case ERROR -> "Error";
        };
        List<String> used = LANES.keySet().stream()
                .filter(lane -> r.timeline().stream().anyMatch(e -> e.system().equals(lane))).toList();
        out.append("<details class=\"").append(r.status()).append('"').append(r.status() == Status.PASSED ? "" : " open")
                .append("><summary><span class=\"status\">").append(status).append("</span><span class=\"name\">")
                .append(escape(r.scenario().name())).append("</span><span class=\"route\">");
        out.append(String.join(", ", used.stream().map(LANES::get).toList()));
        out.append("</span><span class=\"time\">").append(seconds(r.millis()))
                .append("</span></summary><div class=\"body\">");
        if (r.status() != Status.PASSED) {
            String[] parts = r.message().split("\n", 2);
            out.append("<div class=\"problem\"><strong>").append(escape(parts[0])).append("</strong>");
            if (parts.length > 1) {
                out.append("<pre>").append(escape(parts[1].stripIndent())).append("</pre>");
            }
            out.append("</div>");
        }
        trace(out, r, used);
        log(out, r);
        out.append("</div></details>");
    }

    /** One lane per system on a shared time axis, starting at the first step. */
    private static void trace(StringBuilder out, Result r, List<String> used) {
        List<Timeline.Event> steps = r.timeline().stream().filter(e -> e.source().equals("step")).toList();
        if (steps.isEmpty() || used.isEmpty()) {
            return;
        }
        long from = steps.get(0).millis();
        long to = Math.max(from + 1, r.timeline().get(r.timeline().size() - 1).millis());
        // Room at the right edge, so that the last mark is not cut off.
        double span = (to - from) * 1.03;

        out.append("<div class=\"trace\" aria-hidden=\"true\"><div class=\"lane steps\"><b>"
                + "Steps</b><div class=\"track\">");
        StringBuilder cuts = new StringBuilder();
        for (int i = 0; i < steps.size(); i++) {
            double left = percent(steps.get(i).millis() - from, span);
            double right = percent((i + 1 < steps.size() ? steps.get(i + 1).millis() : to) - from, span);
            double width = right - left;
            String text = steps.get(i).text();
            String shown = width > 22 ? text : width > 1.5 ? String.valueOf(i + 1) : "";
            out.append(String.format(Locale.ROOT,
                    "<span class=\"step\" style=\"left:%.2f%%;width:%.2f%%\" data-tip=\"%s\">%s</span>",
                    left, width, escape(text), escape(shown)));
            cuts.append(String.format(Locale.ROOT, "<i class=\"cut\" style=\"left:%.2f%%\"></i>", left));
        }
        out.append("</div><small></small></div>");
        for (String lane : used) {
            List<Timeline.Event> events = r.timeline().stream().filter(e -> e.system().equals(lane)).toList();
            out.append("<div class=\"lane\"><b>").append(LANES.get(lane))
                    .append("</b><div class=\"track\">").append(cuts);
            for (Timeline.Event e : events) {
                out.append(String.format(Locale.ROOT,
                        "<i class=\"mark%s\" style=\"left:%.2f%%\" data-tip=\"%s\"></i>", e.direction().equals("sent") ? " sent" : "",
                        percent(Math.max(from, e.millis()) - from, span),
                        escape(e.millis() + " ms: " + shorten(e.text(), 240))));
            }
            if (r.status() != Status.PASSED) {
                out.append(String.format(Locale.ROOT, "<i class=\"stop\" style=\"left:%.2f%%\"></i>",
                        percent(to - from, span)));
            }
            long sent = events.stream().filter(e -> e.direction().equals("sent")).count();
            long other = events.size() - sent;
            String noun = switch (lane) {
                case "sql" -> " checked";
                case "http" -> " answered";
                case "test", "network", "device" -> events.size() == 1 ? " event" : " events";
                default -> " received";
            };
            out.append("</div><small>").append(sent > 0 ? sent + " sent" : "")
                    .append(sent > 0 && other > 0 ? ", " : "").append(other > 0 ? other + noun : "")
                    .append("</small></div>");
        }
        out.append("<div class=\"axis\"><span></span><div class=\"track\">");
        long interval = tickInterval(to - from);
        for (long t = (from + interval - 1) / interval * interval; t <= to; t += interval) {
            out.append(String.format(Locale.ROOT, "<span class=\"tick\" style=\"left:%.2f%%\">%d ms</span>",
                    percent(t - from, span), t));
        }
        out.append("</div><span></span></div><p class=\"key\"><span><i class=\"open\"></i>sent by the test</span>"
                + "<span><i></i>observed</span>");
        if (r.status() != Status.PASSED) {
            out.append("<span><i class=\"bar\"></i>stopped here</span>");
        }
        out.append("</p></div>");
    }

    private static void log(StringBuilder out, Result r) {
        out.append("<div class=\"scroll\"><table class=\"log\"><tr><th>Time</th><th>Where</th><th>What</th></tr>");
        for (Timeline.Event e : r.timeline()) {
            boolean stop = e.source().equals("failed") || e.source().equals("error");
            String row = stop ? " class=\"stop-row\"" : e.source().equals("step") ? " class=\"step-row\"" : "";
            // The full message is already shown above the trace.
            String text = stop ? e.text().lines().findFirst().orElse("") : e.text();
            out.append("<tr").append(row).append("><td>").append(e.millis()).append(" ms</td><td>")
                    .append(escape(where(e))).append("</td><td>").append(escape(text)).append("</td></tr>");
        }
        out.append("</table></div>");
    }

    private static String where(Timeline.Event e) {
        String name = LANES.get(e.system());
        if (name == null) {
            return e.source().substring(0, 1).toUpperCase(Locale.ROOT) + e.source().substring(1);
        }
        return (name + " " + e.direction()).trim();
    }

    private static double percent(long part, double span) {
        return 100.0 * part / span;
    }

    /** A 1, 2 or 5 step that gives at most six ticks. */
    static long tickInterval(long range) {
        for (long unit = 1; ; unit *= 10) {
            for (long factor : new long[] {1, 2, 5}) {
                if (range / (unit * factor) < 6) {
                    return unit * factor;
                }
            }
        }
    }

    private static String shorten(String text, int max) {
        return text.length() > max ? text.substring(0, max) + "…" : text;
    }

    private static String seconds(long millis) {
        return millis < 1000 ? millis + " ms" : String.format(Locale.ROOT, "%.1f s", millis / 1000.0);
    }
}
