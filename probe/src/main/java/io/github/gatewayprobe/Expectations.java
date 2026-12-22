package io.github.gatewayprobe;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/** Checks a JSON document against a map of dotted path to expected value or operators. */
final class Expectations {
    static final List<String> OPERATORS =
            List.of("eq", "ne", "gt", "gte", "lt", "lte", "contains", "matches", "exists", "type");

    private Expectations() {}

    /** Returns one line per mismatch; empty means the document matches. */
    static List<String> mismatches(JsonNode expected, JsonNode actual) {
        List<String> problems = new ArrayList<>();
        if (!expected.isObject()) {
            check("$", "eq", expected, actual, problems);
            return problems;
        }
        expected.fields().forEachRemaining(e -> {
            JsonNode value = at(actual, e.getKey());
            JsonNode rule = e.getValue();
            if (!rule.isObject()) {
                check(e.getKey(), "eq", rule, value, problems);
            } else {
                rule.fields().forEachRemaining(op -> check(e.getKey(), op.getKey(), op.getValue(), value, problems));
            }
        });
        return problems;
    }

    /** Finds mistakes in the expectation itself, before anything runs. */
    static void validate(JsonNode expected, String where) {
        if (expected.isValueNode() && !expected.isNull()) {
            return; // Shorthand for the whole message.
        }
        if (!expected.isObject() || expected.isEmpty()) {
            throw new ProbeException(where + ": 'match' must be a value, or map at least one path to an expected value");
        }
        for (Map.Entry<String, JsonNode> e : expected.properties()) {
            if (!e.getValue().isObject()) {
                continue;
            }
            if (e.getValue().isEmpty()) {
                throw new ProbeException(where + ": '" + e.getKey() + "' has no operator");
            }
            e.getValue().fieldNames().forEachRemaining(op -> {
                if (!OPERATORS.contains(op)) {
                    throw new ProbeException(where + ": unknown operator '" + op + "' for '" + e.getKey()
                            + "'. Use one of " + OPERATORS + ", or a dotted path for nested fields");
                }
            });
        }
    }

    /** Resolves {@code a.b.0.c}; {@code $} is the whole document. Returns null when the path is absent. */
    static JsonNode at(JsonNode root, String path) {
        if (path.equals("$")) {
            return root;
        }
        JsonNode node = root;
        for (String part : path.split("\\.")) {
            if (node.isArray() && part.matches("\\d{1,9}")) {
                node = node.get(Integer.parseInt(part));
            } else {
                node = node.get(part);
            }
            if (node == null) {
                return null;
            }
        }
        return node;
    }

    private static void check(String path, String op, JsonNode want, JsonNode got, List<String> problems) {
        if (op.equals("exists")) {
            if (want.asBoolean() != (got != null)) {
                problems.add(path + (got == null ? " is missing" : " should not exist but is " + got));
            }
            return;
        }
        if (got == null) {
            problems.add(path + " is missing");
            return;
        }
        boolean ok = switch (op) {
            case "eq" -> same(want, got);
            case "ne" -> !same(want, got);
            case "gt" -> comparable(want, got) && compare(got, want) > 0;
            case "gte" -> comparable(want, got) && compare(got, want) >= 0;
            case "lt" -> comparable(want, got) && compare(got, want) < 0;
            case "lte" -> comparable(want, got) && compare(got, want) <= 0;
            case "contains" -> contains(want, got);
            case "matches" -> regex(want.asText()).matcher(got.asText()).find();
            case "type" -> want.asText().equalsIgnoreCase(got.getNodeType().name());
            default -> throw new ProbeException("Unknown operator '" + op + "' for '" + path + "'");
        };
        if (!ok) {
            problems.add(path + ": expected " + (op.equals("eq") ? "" : op + " ") + want + " but was " + got);
        }
    }

    private static Pattern regex(String text) {
        try {
            return Pattern.compile(text);
        } catch (PatternSyntaxException e) {
            throw new ProbeException("Invalid regular expression '" + text + "': " + e.getDescription());
        }
    }

    private static boolean contains(JsonNode want, JsonNode got) {
        if (got.isArray()) {
            for (JsonNode item : got) {
                if (same(want, item)) {
                    return true;
                }
            }
            return false;
        }
        return got.asText().contains(want.asText());
    }

    private static boolean same(JsonNode a, JsonNode b) {
        return comparable(a, b) ? compare(a, b) == 0 : a.equals(b);
    }

    private static boolean comparable(JsonNode a, JsonNode b) {
        return a.isNumber() && b.isNumber();
    }

    private static int compare(JsonNode a, JsonNode b) {
        BigDecimal left = a.decimalValue();
        return left.compareTo(b.decimalValue());
    }
}
