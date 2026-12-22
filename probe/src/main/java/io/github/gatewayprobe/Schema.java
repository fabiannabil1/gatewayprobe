package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;
import java.util.TreeMap;

/** JSON Schema for scenario files, built from the same action list the loader checks against. */
final class Schema {
    private record Arg(String type, String description) {}

    private static final Map<String, Arg> ARGS = Map.ofEntries(
            Map.entry("topic", new Arg("string", "Topic. mqtt.expect and mqtt.expectNone accept the wildcards + and #.")),
            Map.entry("sequence", new Arg("sequence", "Matches that must arrive in this order; others may come between.")),
            Map.entry("fresh", new Arg("boolean", "Only accept messages since the last step that was not an expectation.")),
            Map.entry("as", new Arg("string", "Publish as this connected device.")),
            Map.entry("clients", new Arg("integer", "Publish from this many connections at once; ${client} counts from 1.")),
            Map.entry("id", new Arg("string", "MQTT client id of the virtual device.")),
            Map.entry("will", new Arg("object", "Last will: topic, payload, retain.")),
            Map.entry("username", new Arg("string", "MQTT user, instead of the one in the connection.")),
            Map.entry("password", new Arg("string", "MQTT password for username.")),
            Map.entry("refused", new Arg("boolean", "Expect the broker to refuse this device.")),
            Map.entry("text", new Arg("string", "One line to send.")),
            Map.entry("proxy", new Arg("string", "Name of the Toxiproxy proxy.")),
            Map.entry("latency", new Arg("duration", "Added delay in each direction.")),
            Map.entry("jitter", new Arg("duration", "Random variation of the delay.")),
            Map.entry("payload", new Arg("any", "A mapping is sent as JSON. Text is sent exactly as written.")),
            Map.entry("qos", new Arg("integer", "MQTT quality of service: 0, 1 (default) or 2.")),
            Map.entry("retain", new Arg("boolean", "Ask the broker to keep the message.")),
            Map.entry("retained", new Arg("boolean", "Also accept messages retained before the scenario. Default false.")),
            Map.entry("repeat", new Arg("integer", "Send this many times; ${i} counts from 1.")),
            Map.entry("interval", new Arg("duration", "Pause between repetitions.")),
            Map.entry("match", new Arg("match", "Dotted path to an expected value, or to a mapping of operators.")),
            Map.entry("within", new Arg("duration", "How long to wait. MQTT and Kafka default to 5s; "
                    + "HTTP and SQL check once unless this is set.")),
            Map.entry("during", new Arg("duration", "How long nothing may match. Default 5s.")),
            Map.entry("count", new Arg("integer", "Require exactly this many matches after waiting the whole window.")),
            Map.entry("key", new Arg("string", "Kafka record key.")),
            Map.entry("path", new Arg("string", "Path appended to baseUrl, already URL-encoded.")),
            Map.entry("method", new Arg("string", "HTTP method. Default GET.")),
            Map.entry("headers", new Arg("object", "Headers, added to those in the connection.")),
            Map.entry("body", new Arg("any", "Request body. A mapping is sent as JSON.")),
            Map.entry("status", new Arg("integer", "Expected status code. Default 200.")),
            Map.entry("save", new Arg("object", "Variable name to response path, for later steps.")),
            Map.entry("query", new Arg("string", "One SQL statement; use ? for parameters.")),
            Map.entry("params", new Arg("array", "Values for the ? placeholders, in order.")),
            Map.entry("rows", new Arg("integer", "Exact number of rows.")));

    private Schema() {}

    static ObjectNode build() {
        ObjectNode root = object();
        root.put("$schema", "https://json-schema.org/draft/2020-12/schema").put("title", "gatewayprobe scenario file");
        root.putArray("required").add("scenarios");
        ObjectNode properties = root.putObject("properties");
        properties.putObject("name").put("type", "string").put("description", "Suite name shown in reports.");
        ObjectNode scenario = properties.putObject("scenarios").put("type", "array").put("minItems", 1)
                .putObject("items").put("type", "object").put("additionalProperties", false);
        scenario.putArray("required").add("name").add("steps");
        ObjectNode fields = scenario.putObject("properties");
        fields.putObject("name").put("type", "string").put("description", "The behaviour, stated as a fact.");
        fields.putObject("tags").put("type", "array").putObject("items").put("type", "string");
        fields.putObject("vars").put("type", "object").put("description", "Variables, used as ${name}.");
        fields.putObject("data").put("type", "array").put("minItems", 1)
                .put("description", "Runs the scenario once per row; each key becomes a variable.")
                .putObject("items").put("type", "object");
        properties.putObject("before").put("$ref", "#/$defs/steps")
                .put("description", "Steps to run before each scenario in this file.");
        for (ObjectNode target : new ObjectNode[] {properties, fields}) {
            target.putObject("after").put("$ref", "#/$defs/steps")
                    .put("description", "Cleanup steps. They run even when the scenario failed.");
        }
        fields.putObject("steps").put("$ref", "#/$defs/steps");
        ObjectNode definitions = root.putObject("$defs");
        ArrayNode steps = definitions.putObject("steps").put("type", "array").put("minItems", 1)
                .putObject("items").putArray("oneOf");
        new TreeMap<>(Suite.ACTIONS).forEach((name, action) -> steps.add(step(name, action)));

        ObjectNode operators = definitions.putObject("operators").put("type", "object")
                .put("minProperties", 1).put("additionalProperties", false).putObject("properties");
        Expectations.OPERATORS.forEach(operators::putObject);
        return root;
    }

    private static ObjectNode step(String name, Suite.Action action) {
        ObjectNode step = object();
        step.putArray("required").add(name);
        ObjectNode args = step.putObject("properties").putObject(name);
        if (name.equals("wait")) {
            type(args, "duration");
            return step;
        }
        args.put("type", "object").put("additionalProperties", false);
        ArrayNode required = args.putArray("required");
        action.required().stream().sorted().forEach(required::add);
        ObjectNode properties = args.putObject("properties");
        action.all().forEach(key -> {
            Arg arg = ARGS.get(key);
            type(properties.putObject(key).put("description", arg.description()), arg.type());
        });
        return step;
    }

    private static void type(ObjectNode node, String type) {
        switch (type) {
            case "any" -> { }
            case "duration" -> node.put("type", "string").put("pattern", "^\\d+(ms|s|m|h|d)$");
            case "sequence" -> {
                node.put("type", "array").put("minItems", 2);
                type(node.putObject("items"), "match");
            }
            case "match" -> {
                node.putArray("type").add("object").add("string").add("number").add("boolean");
                node.put("minProperties", 1);
                ObjectNode value = node.putObject("additionalProperties");
                value.putObject("if").put("type", "object");
                value.putObject("then").put("$ref", "#/$defs/operators");
            }
            // Numbers and booleans may also come from a variable.
            case "integer", "boolean" -> {
                ArrayNode options = node.putArray("anyOf");
                options.addObject().put("type", type);
                options.addObject().put("type", "string").put("pattern", "^\\$\\{[^}]+\\}$");
            }
            default -> node.put("type", type);
        }
    }

    private static ObjectNode object() {
        return Json.MAPPER.createObjectNode().put("type", "object").put("additionalProperties", false);
    }
}
