package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Breaks and repairs connections through a Toxiproxy server that sits between the parts of the system. */
final class NetworkLink implements AutoCloseable {
    private final String url;
    private final Timeline timeline;
    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5)).build();
    private boolean disturbed;

    NetworkLink(JsonNode config, Timeline timeline) {
        this.url = config.path("url").asText();
        this.timeline = timeline;
    }

    /** Closes the connections and refuses new ones, like a server that is down. */
    void cut(String proxy) {
        disturbed = true;
        send("/proxies/" + proxy, Json.MAPPER.createObjectNode().put("enabled", false));
        timeline.add("network", proxy + " is cut");
    }

    /** Keeps connections open but lets nothing through, like a lost radio link. */
    void hang(String proxy) {
        for (String stream : new String[] {"upstream", "downstream"}) {
            toxic(proxy, "timeout", stream, Json.MAPPER.createObjectNode().put("timeout", 0));
        }
        timeline.add("network", proxy + " hangs");
    }

    void slow(String proxy, Duration latency, Duration jitter) {
        for (String stream : new String[] {"upstream", "downstream"}) {
            toxic(proxy, "latency", stream, Json.MAPPER.createObjectNode()
                    .put("latency", latency.toMillis()).put("jitter", jitter.toMillis()));
        }
        timeline.add("network", proxy + " is slower by " + latency.toMillis() + " ms each way");
    }

    void restore() {
        reset();
        timeline.add("network", "restored");
    }

    /** Undoes every disturbance, including one left behind by an interrupted run. */
    void reset() {
        send("/reset", null);
        disturbed = false;
    }

    private void toxic(String proxy, String type, String stream, ObjectNode attributes) {
        disturbed = true;
        ObjectNode body = Json.MAPPER.createObjectNode().put("name", "gatewayprobe-" + type + "-" + stream)
                .put("type", type).put("stream", stream);
        body.set("attributes", attributes);
        send("/proxies/" + proxy + "/toxics", body);
    }

    private void send(String path, ObjectNode body) {
        try {
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(url + path))
                    .timeout(Duration.ofSeconds(10))
                    .POST(body == null ? HttpRequest.BodyPublishers.noBody()
                            : HttpRequest.BodyPublishers.ofString(body.toString())).build(),
                    HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() >= 300) {
                throw new ProbeException("Toxiproxy refused " + path + ": " + response.body());
            }
        } catch (IOException | IllegalArgumentException e) {
            throw new ProbeException("Cannot reach Toxiproxy at " + url + ": " + e, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ProbeException("Interrupted while calling Toxiproxy");
        }
    }

    @Override
    public void close() {
        if (disturbed) {
            reset();
        }
    }
}
