package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.hivemq.client.mqtt.MqttClient;
import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt3.Mqtt3AsyncClient;
import com.hivemq.client.mqtt.mqtt3.exceptions.Mqtt3ConnAckException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** MQTT 3.1.1 connections for one scenario: listeners, a default publisher and virtual devices. */
final class MqttLink implements AutoCloseable {
    private final JsonNode config;
    private final Timeline timeline;
    private final List<Mqtt3AsyncClient> clients = new ArrayList<>();
    private final Map<String, Recorder> recorders = new HashMap<>();
    private final Map<String, Mqtt3AsyncClient> devices = new HashMap<>();
    private final Map<String, JsonNode> deviceOptions = new HashMap<>();
    private Mqtt3AsyncClient publisher;

    MqttLink(JsonNode config, Timeline timeline) {
        this.config = config;
        this.timeline = timeline;
    }

    /**
     * Subscribes once per filter. Each filter has its own client because brokers may deliver a message twice to a
     * client with overlapping subscriptions, which would break exact counts.
     */
    void subscribe(String filter, boolean retained) {
        String key = key(filter, retained);
        if (recorders.containsKey(key)) {
            return;
        }
        Recorder recorder = new Recorder();
        Mqtt3AsyncClient client = open(randomId(), config);
        try {
            client.subscribeWith().topicFilter(filter).qos(MqttQos.EXACTLY_ONCE).callback(message -> {
                if (message.isRetain() && !retained) {
                    return; // Left over from before this scenario.
                }
                String text = new String(message.getPayloadAsBytes(), StandardCharsets.UTF_8);
                timeline.add("mqtt ←", message.getTopic() + " " + text);
                recorder.add(message.getTopic().toString(), text);
            }).send().get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new ProbeException("Cannot subscribe to MQTT filter '" + filter + "': " + e.getMessage(), e);
        }
        recorders.put(key, recorder);
    }

    Recorder recorder(String filter, boolean retained) {
        return recorders.get(key(filter, retained));
    }

    Collection<Recorder> recorders() {
        return recorders.values();
    }

    /** Connects a virtual device with its own client id and, optionally, credentials and a last will. */
    void connectDevice(JsonNode args) {
        String id = args.get("id").asText();
        if (devices.containsKey(id)) {
            throw new ProbeException("Device '" + id + "' is already connected");
        }
        boolean refused = args.path("refused").asBoolean();
        try {
            devices.put(id, open(id, args));
            deviceOptions.put(id, args);
        } catch (ProbeException e) {
            if (refused && e.getCause() != null && e.getCause().getCause() instanceof Mqtt3ConnAckException) {
                timeline.add("device", id + " was refused by the broker");
                return;
            }
            throw e;
        }
        timeline.add("device", id + " connected");
        if (refused) {
            throw new ExpectationFailed("The broker should refuse device '" + id + "' but accepted it");
        }
    }

    /**
     * Ends a device's connection without a goodbye. A second connection with the same client id makes the broker
     * close the first one, which by the MQTT specification publishes its last will.
     */
    void dropDevice(String id) {
        device(id);
        ObjectNode login = deviceOptions.get(id).deepCopy();
        login.remove("will");
        Mqtt3AsyncClient takeover = open(id, login);
        devices.remove(id);
        timeline.add("device", id + " lost its connection");
        disconnect(takeover);
    }

    void disconnectDevice(String id) {
        disconnect(device(id));
        devices.remove(id);
        timeline.add("device", id + " disconnected");
    }

    private Mqtt3AsyncClient device(String id) {
        Mqtt3AsyncClient device = devices.get(id);
        if (device == null) {
            throw new ProbeException("Device '" + id + "' is not connected. Connected: " + devices.keySet());
        }
        return device;
    }

    /** Opens the default publisher, or finds the device to publish as. */
    Mqtt3AsyncClient sender(String device) {
        if (device != null) {
            return device(device);
        }
        if (publisher == null) {
            publisher = open(randomId(), config);
        }
        return publisher;
    }

    /** Opens many connections at once, so that a fleet does not have to wait for its members one by one. */
    List<Mqtt3AsyncClient> openMany(int count) {
        List<CompletableFuture<Mqtt3AsyncClient>> opening = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            opening.add(CompletableFuture.supplyAsync(() -> open(randomId(), config)));
        }
        try {
            return opening.stream().map(CompletableFuture::join).toList();
        } catch (java.util.concurrent.CompletionException e) {
            throw e.getCause() instanceof ProbeException p ? p : new ProbeException(e.getMessage(), e);
        }
    }

    CompletableFuture<?> publish(Mqtt3AsyncClient client, String topic, String payload, int qos, boolean retain) {
        MqttQos level = MqttQos.fromCode(qos);
        if (level == null) {
            throw new ProbeException("MQTT qos must be 0, 1 or 2 but was " + qos);
        }
        return client.publishWith().topic(topic).qos(level).retain(retain)
                .payload(payload.getBytes(StandardCharsets.UTF_8)).send();
    }

    void finish(CompletableFuture<?> publishing) {
        try {
            publishing.get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new ProbeException("Cannot publish to MQTT: " + e.getMessage(), e);
        }
    }

    private static String key(String filter, boolean retained) {
        return retained + " " + filter;
    }

    private static String randomId() {
        return "gatewayprobe-" + UUID.randomUUID();
    }

    /** {@code options} may carry username, password and will; the username falls back to the connection's. */
    private Mqtt3AsyncClient open(String id, JsonNode options) {
        String url = config.path("url").asText();
        try {
            URI uri = URI.create(url);
            boolean tls = switch (String.valueOf(uri.getScheme())) {
                case "mqtt", "tcp" -> false;
                case "mqtts", "ssl" -> true;
                default -> throw new ProbeException("MQTT url must start with mqtt:// or mqtts:// but was " + url);
            };
            var builder = MqttClient.builder().useMqttVersion3().identifier(id).serverHost(uri.getHost())
                    .serverPort(uri.getPort() > 0 ? uri.getPort() : tls ? 8883 : 1883);
            if (tls) {
                builder = builder.sslWithDefaultConfig();
            }
            JsonNode login = options.hasNonNull("username") ? options : config;
            if (login.hasNonNull("username")) {
                builder = builder.simpleAuth().username(login.get("username").asText())
                        .password(login.path("password").asText().getBytes(StandardCharsets.UTF_8)).applySimpleAuth();
            }
            JsonNode will = options.path("will");
            if (will.isObject()) {
                builder = builder.willPublish().topic(will.path("topic").asText())
                        .payload(Json.toPayload(will.has("payload") ? will.get("payload")
                                : JsonNodeFactory.instance.textNode("")).getBytes(StandardCharsets.UTF_8))
                        .qos(MqttQos.AT_LEAST_ONCE).retain(will.path("retain").asBoolean()).applyWillPublish();
            }
            Mqtt3AsyncClient client = builder.buildAsync();
            client.connect().get(10, TimeUnit.SECONDS);
            synchronized (clients) {
                clients.add(client);
            }
            return client;
        } catch (ProbeException e) {
            throw e;
        } catch (Exception e) {
            throw new ProbeException("Cannot connect to MQTT broker " + url + ": " + e.getMessage(), e);
        }
    }

    private static void disconnect(Mqtt3AsyncClient client) {
        try {
            client.disconnect().get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            // The connection is already gone.
        }
    }

    @Override
    public void close() {
        List<CompletableFuture<Void>> closing = clients.stream().map(Mqtt3AsyncClient::disconnect).toList();
        for (CompletableFuture<Void> c : closing) {
            try {
                c.get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                // The connection is already gone.
            }
        }
    }
}
