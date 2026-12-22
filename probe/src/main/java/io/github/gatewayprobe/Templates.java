package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Expands <code>${...}</code>: scenario variables, <code>${env.NAME:-default}</code>, <code>${uuid}</code>,
 * and <code>${now}</code>, <code>${now-1h}</code>, <code>${now+5m}</code>.
 * A string that is only one variable keeps the type of its value, so numbers stay numbers.
 */
final class Templates {
    private static final Pattern VARIABLE = Pattern.compile("\\$\\{([^}]*)}");
    private static final Pattern NOW = Pattern.compile("now(?:([+-])(\\w+))?");
    private static final Pattern ENV = Pattern.compile("env\\.(\\w+)(?::-(.*))?");
    private static final JsonNodeFactory NODES = JsonNodeFactory.instance;

    private Templates() {}

    static JsonNode expand(JsonNode node, Map<String, JsonNode> vars) {
        if (node.isTextual()) {
            return expandText(node.textValue(), vars);
        }
        if (node.isArray()) {
            ArrayNode out = NODES.arrayNode();
            node.forEach(child -> out.add(expand(child, vars)));
            return out;
        }
        if (node.isObject()) {
            ObjectNode out = NODES.objectNode();
            node.fields().forEachRemaining(e -> out.set(e.getKey(), expand(e.getValue(), vars)));
            return out;
        }
        return node;
    }

    private static JsonNode expandText(String text, Map<String, JsonNode> vars) {
        Matcher m = VARIABLE.matcher(text);
        if (m.matches()) {
            return resolve(m.group(1), vars);
        }
        m.reset();
        StringBuilder out = new StringBuilder();
        while (m.find()) {
            m.appendReplacement(out, Matcher.quoteReplacement(Json.toPayload(resolve(m.group(1), vars))));
        }
        return NODES.textNode(m.appendTail(out).toString());
    }

    private static JsonNode resolve(String name, Map<String, JsonNode> vars) {
        if (vars.containsKey(name)) {
            return vars.get(name);
        }
        if (name.equals("uuid")) {
            return NODES.textNode(UUID.randomUUID().toString());
        }
        Matcher now = NOW.matcher(name);
        if (now.matches()) {
            Instant t = Instant.now();
            if (now.group(1) != null) {
                var offset = Durations.parse(now.group(2));
                t = now.group(1).equals("+") ? t.plus(offset) : t.minus(offset);
            }
            return NODES.textNode(t.toString());
        }
        Matcher env = ENV.matcher(name);
        if (env.matches()) {
            String value = System.getenv(env.group(1));
            if (value == null || value.isEmpty()) {
                value = env.group(2);
            }
            if (value == null) {
                throw new ProbeException("Environment variable " + env.group(1) + " is not set");
            }
            return NODES.textNode(value);
        }
        throw new ProbeException("Unknown variable ${" + name + "}. Known: " + vars.keySet());
    }
}
