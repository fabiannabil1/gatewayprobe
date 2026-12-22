package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/** Loads scenario files and rejects mistakes before anything is sent. */
public final class Suite {
    public static final String CONFIG_FILE = "gatewayprobe.yaml";

    /** One step: an action such as {@code mqtt.publish} and its arguments. */
    record Step(String action, JsonNode args) {}

    /** One runnable scenario; a scenario with a data table becomes one of these per row. */
    public record Scenario(String suite, String name, Set<String> tags, Map<String, JsonNode> vars, List<Step> steps) {
        @Override
        public String toString() {
            return suite + " / " + name;
        }
    }

    record Action(Set<String> required, Set<String> optional) {
        Set<String> all() {
            Set<String> all = new java.util.TreeSet<>(required);
            all.addAll(optional);
            return all;
        }
    }

    private static final Set<String> CONNECTIONS = Set.of("mqtt", "kafka", "http", "sql");
    static final Map<String, Action> ACTIONS = Map.of(
            "mqtt.publish", new Action(Set.of("topic", "payload"), Set.of("qos", "retain", "repeat", "interval")),
            "mqtt.expect", new Action(Set.of("topic"), Set.of("match", "within", "count", "retained")),
            "mqtt.expectNone", new Action(Set.of("topic"), Set.of("match", "during", "retained")),
            "kafka.publish", new Action(Set.of("topic", "payload"), Set.of("key")),
            "kafka.expect", new Action(Set.of("topic"), Set.of("match", "within", "count")),
            "kafka.expectNone", new Action(Set.of("topic"), Set.of("match", "during")),
            "http.request", new Action(Set.of("path"),
                    Set.of("method", "headers", "body", "status", "match", "within", "save")),
            "sql.expect", new Action(Set.of("query"), Set.of("params", "rows", "match", "within")),
            "wait", new Action(Set.of(), Set.of()));

    private final JsonNode config;
    private final List<Scenario> scenarios;

    private Suite(JsonNode config, List<Scenario> scenarios) {
        this.config = config;
        this.scenarios = scenarios;
    }

    JsonNode config() {
        return config;
    }

    public List<Scenario> scenarios() {
        return scenarios;
    }

    /** Keeps scenarios that carry at least one of the tags; no tags keeps everything. */
    public Suite withTags(Collection<String> tags) {
        if (tags.isEmpty()) {
            return this;
        }
        return new Suite(config, scenarios.stream().filter(s -> s.tags().stream().anyMatch(tags::contains)).toList());
    }

    /** Loads a scenario file or directory, with {@value #CONFIG_FILE} from the same directory. */
    public static Suite load(Path path) {
        return load(path, null);
    }

    public static Suite load(Path path, Path configFile) {
        if (!Files.exists(path)) {
            throw new ProbeException("No such file or directory: " + path);
        }
        Path dir = Files.isDirectory(path) ? path : path.toAbsolutePath().getParent();
        Path configPath = configFile != null ? configFile : dir.resolve(CONFIG_FILE);
        JsonNode config = Templates.expand(readYaml(configPath), Map.of());
        config.fieldNames().forEachRemaining(name -> {
            if (!CONNECTIONS.contains(name)) {
                throw new ProbeException(configPath + ": unknown connection '" + name + "'. Use " + CONNECTIONS);
            }
        });
        List<Scenario> scenarios = new ArrayList<>();
        for (Path file : scenarioFiles(path)) {
            parse(file, config, scenarios);
        }
        if (scenarios.isEmpty()) {
            throw new ProbeException("No scenarios found in " + path);
        }
        return new Suite(config, List.copyOf(scenarios));
    }

    private static List<Path> scenarioFiles(Path path) {
        if (!Files.isDirectory(path)) {
            return List.of(path);
        }
        try (Stream<Path> files = Files.walk(path)) {
            return files.filter(Files::isRegularFile)
                    .filter(f -> f.toString().endsWith(".yaml") || f.toString().endsWith(".yml"))
                    .filter(f -> !f.getFileName().toString().equals(CONFIG_FILE))
                    .sorted().toList();
        } catch (IOException e) {
            throw new ProbeException("Cannot read " + path, e);
        }
    }

    private static JsonNode readYaml(Path file) {
        try {
            JsonNode node = Json.YAML.readTree(file.toFile());
            if (node == null || !node.isObject()) {
                throw new ProbeException(file + ": expected a YAML mapping");
            }
            return node;
        } catch (IOException e) {
            throw new ProbeException("Cannot read " + file + ": " + e.getMessage(), e);
        }
    }

    private static void parse(Path file, JsonNode config, List<Scenario> out) {
        JsonNode root = readYaml(file);
        onlyKeys(root, Set.of("name", "scenarios"), file.toString());
        String suite = root.path("name").asText(file.getFileName().toString());
        if (!root.path("scenarios").isArray()) {
            throw new ProbeException(file + ": 'scenarios' must be a list");
        }
        for (JsonNode node : root.get("scenarios")) {
            String name = node.path("name").asText("");
            String where = file + ": scenario '" + name + "'";
            if (name.isBlank()) {
                throw new ProbeException(file + ": every scenario needs a name");
            }
            onlyKeys(node, Set.of("name", "tags", "vars", "data", "steps"), where);
            List<Step> steps = steps(node.path("steps"), config, where);
            Set<String> tags = new java.util.TreeSet<>();
            node.path("tags").forEach(t -> tags.add(t.asText()));

            JsonNode rows = node.get("data");
            if (rows == null) {
                rows = JsonNodeFactory.instance.arrayNode().add(JsonNodeFactory.instance.objectNode());
            } else if (!rows.isArray() || rows.isEmpty()) {
                throw new ProbeException(where + ": 'data' must be a non-empty list of rows");
            }
            for (JsonNode row : rows) {
                Map<String, JsonNode> vars = new java.util.LinkedHashMap<>();
                node.path("vars").fields().forEachRemaining(e -> vars.put(e.getKey(), e.getValue()));
                row.fields().forEachRemaining(e -> vars.put(e.getKey(), e.getValue()));
                String label = row.isEmpty() ? name : name + " [" + describe(row) + "]";
                out.add(new Scenario(suite, label, tags, vars, steps));
            }
        }
    }

    /** Names a data row by its plain values; whole payloads would bury the scenario name. */
    private static String describe(JsonNode row) {
        List<String> parts = new ArrayList<>();
        row.fields().forEachRemaining(e -> {
            String value = e.getValue().asText();
            if (e.getValue().isValueNode()) {
                parts.add(e.getKey() + ": " + (value.length() > 40 ? value.substring(0, 40) + "…" : value));
            }
        });
        return parts.isEmpty() ? String.join(", ", row.properties().stream().map(Map.Entry::getKey).toList())
                : String.join(", ", parts);
    }

    private static List<Step> steps(JsonNode nodes, JsonNode config, String where) {
        if (!nodes.isArray() || nodes.isEmpty()) {
            throw new ProbeException(where + ": 'steps' must be a non-empty list");
        }
        List<Step> steps = new ArrayList<>();
        for (JsonNode node : nodes) {
            String at = where + ", step " + (steps.size() + 1);
            if (!node.isObject() || node.size() != 1) {
                throw new ProbeException(at + ": a step is one action, such as '- mqtt.publish: {...}'");
            }
            String name = node.fieldNames().next();
            JsonNode args = node.get(name);
            Action action = ACTIONS.get(name);
            if (action == null) {
                throw new ProbeException(at + ": unknown action '" + name + "'. Use one of "
                        + new java.util.TreeSet<>(ACTIONS.keySet()));
            }
            at += " (" + name + ")";
            if (name.equals("wait")) {
                Durations.parse(args.asText());
            } else {
                checkArgs(args, action, at);
                String connection = name.substring(0, name.indexOf('.'));
                if (!config.has(connection)) {
                    throw new ProbeException(at + ": no '" + connection + "' connection in " + CONFIG_FILE);
                }
            }
            steps.add(new Step(name, args));
        }
        return List.copyOf(steps);
    }

    private static void checkArgs(JsonNode args, Action action, String where) {
        if (!args.isObject()) {
            throw new ProbeException(where + ": arguments must be a mapping");
        }
        for (String key : action.required()) {
            if (!args.has(key)) {
                throw new ProbeException(where + ": '" + key + "' is required");
            }
        }
        onlyKeys(args, action.all(), where);
        if (args.has("match")) {
            Expectations.validate(args.get("match"), where);
        }
        for (String key : List.of("within", "during", "interval")) {
            if (args.has(key)) {
                Durations.parse(args.get(key).asText());
            }
        }
    }

    private static void onlyKeys(JsonNode node, Set<String> known, String where) {
        node.fieldNames().forEachRemaining(key -> {
            if (!known.contains(key)) {
                throw new ProbeException(where + ": unknown key '" + key + "'. Use " + new java.util.TreeSet<>(known));
            }
        });
    }
}
