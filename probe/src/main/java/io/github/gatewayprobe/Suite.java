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
    public record Scenario(String suite, String name, Set<String> tags, Map<String, JsonNode> vars, List<Step> steps,
            List<Step> after) {
        Scenario(String suite, String name, Set<String> tags, Map<String, JsonNode> vars, List<Step> steps) {
            this(suite, name, tags, vars, steps, List.of());
        }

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

    private static final Set<String> CONNECTIONS = new java.util.TreeSet<>(Set.of("mqtt", "kafka", "http", "sql", "net", "serial"));
    static final Map<String, Action> ACTIONS = Map.ofEntries(
            Map.entry("mqtt.publish", new Action(Set.of("topic", "payload"),
                    Set.of("qos", "retain", "repeat", "interval", "as", "clients"))),
            Map.entry("mqtt.expect", new Action(Set.of("topic"),
                    Set.of("match", "sequence", "within", "count", "fresh", "retained"))),
            Map.entry("mqtt.expectNone", new Action(Set.of("topic"), Set.of("match", "during", "fresh", "retained"))),
            Map.entry("device.connect", new Action(Set.of("id"), Set.of("will", "username", "password", "refused"))),
            Map.entry("device.drop", new Action(Set.of("id"), Set.of())),
            Map.entry("device.disconnect", new Action(Set.of("id"), Set.of())),
            Map.entry("kafka.publish", new Action(Set.of("topic", "payload"), Set.of("key"))),
            Map.entry("kafka.expect", new Action(Set.of("topic"),
                    Set.of("match", "sequence", "within", "count", "fresh"))),
            Map.entry("kafka.expectNone", new Action(Set.of("topic"), Set.of("match", "during", "fresh"))),
            Map.entry("serial.write", new Action(Set.of("text"), Set.of())),
            Map.entry("serial.expect", new Action(Set.of(), Set.of("match", "sequence", "within", "count", "fresh"))),
            Map.entry("serial.expectNone", new Action(Set.of(), Set.of("match", "during", "fresh"))),
            Map.entry("net.cut", new Action(Set.of("proxy"), Set.of())),
            Map.entry("net.hang", new Action(Set.of("proxy"), Set.of())),
            Map.entry("net.slow", new Action(Set.of("proxy", "latency"), Set.of("jitter"))),
            Map.entry("net.restore", new Action(Set.of(), Set.of())),
            Map.entry("http.request", new Action(Set.of("path"),
                    Set.of("method", "headers", "body", "status", "match", "within", "save"))),
            Map.entry("sql.expect", new Action(Set.of("query"), Set.of("params", "rows", "match", "within"))),
            Map.entry("sql.execute", new Action(Set.of("query"), Set.of("params"))),
            Map.entry("wait", new Action(Set.of(), Set.of())));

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
        JsonNode config = readConfig(configPath);
        List<Scenario> scenarios = new ArrayList<>();
        for (Path file : scenarioFiles(path)) {
            parse(file, config, scenarios);
        }
        if (scenarios.isEmpty()) {
            throw new ProbeException("No scenarios found in " + path);
        }
        return new Suite(config, List.copyOf(scenarios));
    }

    static JsonNode readConfig(Path file) {
        JsonNode config = Templates.expand(readYaml(file), Map.of());
        config.fieldNames().forEachRemaining(name -> {
            if (!CONNECTIONS.contains(name)) {
                throw new ProbeException(file + ": unknown connection '" + name + "'. Use " + CONNECTIONS);
            }
        });
        return config;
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
            JsonNode node = Json.readYaml(file);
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
        onlyKeys(root, Set.of("name", "before", "after", "scenarios"), file.toString());
        String suite = root.path("name").asText(file.getFileName().toString());
        if (!root.path("scenarios").isArray()) {
            throw new ProbeException(file + ": 'scenarios' must be a list");
        }
        List<Step> before = root.has("before") ? steps(root.get("before"), config, file + ": before") : List.of();
        List<Step> afterAll = root.has("after") ? steps(root.get("after"), config, file + ": after") : List.of();
        for (JsonNode node : root.get("scenarios")) {
            String name = node.path("name").asText("");
            String where = file + ": scenario '" + name + "'";
            if (name.isBlank()) {
                throw new ProbeException(file + ": every scenario needs a name");
            }
            onlyKeys(node, Set.of("name", "tags", "vars", "data", "steps", "after"), where);
            List<Step> steps = concat(before, steps(node.path("steps"), config, where));
            List<Step> after = concat(node.has("after") ? steps(node.get("after"), config, where + ", after")
                    : List.of(), afterAll);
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
                out.add(new Scenario(suite, label, tags, vars, steps, after));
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

    private static List<Step> concat(List<Step> first, List<Step> second) {
        return Stream.concat(first.stream(), second.stream()).toList();
    }

    private static List<Step> steps(JsonNode nodes, JsonNode config, String where) {
        if (!nodes.isArray() || nodes.isEmpty()) {
            throw new ProbeException(where + ": expected a non-empty list of steps");
        }
        List<Step> steps = new ArrayList<>();
        for (JsonNode node : nodes) {
            String at = where + ", step " + (steps.size() + 1);
            if (!node.isObject() || node.size() != 1) {
                throw new ProbeException(at + ": a step is one action, such as '- mqtt.publish: {...}'");
            }
            String name = node.fieldNames().next();
            JsonNode args = node.get(name);
            steps.add(step(name, args, config, at));
        }
        return List.copyOf(steps);
    }

    /** Builds and checks one step from Java values. */
    static Step step(String name, Object args, JsonNode config) {
        return step(name, Json.MAPPER.valueToTree(args), config, "Step");
    }

    private static Step step(String name, JsonNode args, JsonNode config, String at) {
        Action action = ACTIONS.get(name);
        if (action == null) {
            throw new ProbeException(at + ": unknown action '" + name + "'. Use one of "
                    + new java.util.TreeSet<>(ACTIONS.keySet()));
        }
        String where = at + " (" + name + ")";
        if (name.equals("wait")) {
            Durations.parse(args.asText());
            return new Step(name, args);
        }
        checkArgs(args, action, where);
        String prefix = name.substring(0, name.indexOf('.'));
        String connection = prefix.equals("device") ? "mqtt" : prefix;
        if (!config.has(connection)) {
            throw new ProbeException(where + ": no '" + connection + "' connection in " + CONFIG_FILE);
        }
        return new Step(name, args);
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
        if (args.has("sequence")) {
            if (!args.get("sequence").isArray() || args.get("sequence").size() < 2) {
                throw new ProbeException(where + ": 'sequence' must list at least two matches");
            }
            if (args.has("match") || args.has("count")) {
                throw new ProbeException(where + ": 'sequence' cannot be combined with 'match' or 'count'");
            }
            args.get("sequence").forEach(match -> Expectations.validate(match, where));
        }
        if (args.has("clients") && args.has("as")) {
            throw new ProbeException(where + ": 'clients' cannot be combined with 'as'");
        }
        if (args.has("will")) {
            JsonNode will = args.get("will");
            if (!will.isObject() || !will.has("topic")) {
                throw new ProbeException(where + ": 'will' needs a topic");
            }
            onlyKeys(will, Set.of("topic", "payload", "retain"), where + ", will");
        }
        for (String key : List.of("within", "during", "interval", "latency", "jitter")) {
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
