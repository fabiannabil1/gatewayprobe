package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import com.hivemq.client.mqtt.MqttClient;
import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt3.Mqtt3BlockingClient;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** MQTT 3.1.1 connections for one scenario. */
final class MqttLink implements AutoCloseable {
    private final JsonNode config;
    private final Timeline timeline;
    private final List<Mqtt3BlockingClient> clients = new ArrayList<>();
    private final Map<String, Recorder> recorders = new HashMap<>();
    private Mqtt3BlockingClient publisher;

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
        try {
            connect().toAsync().subscribeWith().topicFilter(filter).qos(MqttQos.EXACTLY_ONCE).callback(message -> {
                if (message.isRetain() && !retained) {
                    return; // Left over from before this scenario.
                }
                String text = new String(message.getPayloadAsBytes(), StandardCharsets.UTF_8);
                timeline.add("mqtt ←", message.getTopic() + " " + text);
                recorder.add(message.getTopic().toString(), text);
            }).send().get(10, TimeUnit.SECONDS);
        } catch (ProbeException e) {
            throw e;
        } catch (Exception e) {
            throw new ProbeException("Cannot subscribe to MQTT filter '" + filter + "': " + e.getMessage(), e);
        }
        recorders.put(key, recorder);
    }

    Recorder recorder(String filter, boolean retained) {
        return recorders.get(key(filter, retained));
    }

    void publish(String topic, String payload, int qos, boolean retain) {
        if (publisher == null) {
            publisher = connect();
        }
        timeline.add("mqtt →", topic + " " + payload);
        try {
            publisher.toAsync().publishWith().topic(topic).qos(qos(qos)).retain(retain)
                    .payload(payload.getBytes(StandardCharsets.UTF_8)).send().get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new ProbeException("Cannot publish to MQTT topic '" + topic + "': " + e.getMessage(), e);
        }
    }

    private static MqttQos qos(int code) {
        MqttQos qos = MqttQos.fromCode(code);
        if (qos == null) {
            throw new ProbeException("MQTT qos must be 0, 1 or 2 but was " + code);
        }
        return qos;
    }

    private static String key(String filter, boolean retained) {
        return retained + " " + filter;
    }

    private Mqtt3BlockingClient connect() {
        String url = config.path("url").asText();
        try {
            URI uri = URI.create(url);
            boolean tls = switch (String.valueOf(uri.getScheme())) {
                case "mqtt", "tcp" -> false;
                case "mqtts", "ssl" -> true;
                default -> throw new ProbeException("MQTT url must start with mqtt:// or mqtts:// but was " + url);
            };
            var builder = MqttClient.builder().useMqttVersion3()
                    .identifier("gatewayprobe-" + UUID.randomUUID())
                    .serverHost(uri.getHost())
                    .serverPort(uri.getPort() > 0 ? uri.getPort() : tls ? 8883 : 1883);
            if (tls) {
                builder = builder.sslWithDefaultConfig();
            }
            if (config.hasNonNull("username")) {
                builder = builder.simpleAuth().username(config.get("username").asText())
                        .password(config.path("password").asText().getBytes(StandardCharsets.UTF_8)).applySimpleAuth();
            }
            Mqtt3BlockingClient client = builder.buildBlocking();
            client.toAsync().connect().get(10, TimeUnit.SECONDS);
            clients.add(client);
            return client;
        } catch (ProbeException e) {
            throw e;
        } catch (Exception e) {
            throw new ProbeException("Cannot connect to MQTT broker " + url + ": " + e.getMessage(), e);
        }
    }

    @Override
    public void close() {
        for (Mqtt3BlockingClient client : clients) {
            try {
                client.disconnect();
            } catch (RuntimeException e) {
                // The broker already dropped the connection.
            }
        }
    }
}
