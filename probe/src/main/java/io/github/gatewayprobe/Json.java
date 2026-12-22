package io.github.gatewayprobe;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.fasterxml.jackson.dataformat.yaml.YAMLParser;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

final class Json {
    static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    static final ObjectMapper YAML = new ObjectMapper(YAMLFactory.builder()
            // ON and OFF are everyday payloads here, not booleans.
            .enable(YAMLParser.Feature.PARSE_BOOLEAN_LIKE_WORDS_AS_STRINGS).build())
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

    private Json() {}

    /** Parses JSON, or wraps the raw text in a string node when it is not JSON. */
    static JsonNode parseLenient(String text) {
        try {
            JsonNode node = MAPPER.readTree(text);
            return node == null || node.isMissingNode() ? MAPPER.getNodeFactory().textNode(text) : node;
        } catch (JsonProcessingException e) {
            return MAPPER.getNodeFactory().textNode(text);
        }
    }

    /** Strings are sent as they are, so that broken payloads can be tested; everything else becomes JSON. */
    static String toPayload(JsonNode node) {
        return node.isTextual() ? node.textValue() : node.toString();
    }

    static String resource(String name) {
        try (InputStream in = Json.class.getResourceAsStream(name)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Reads one YAML document. Unlike Jackson's own tree reader, this resolves anchors and aliases. */
    static JsonNode readYaml(java.nio.file.Path file) throws IOException {
        try (YAMLParser parser = (YAMLParser) YAML.createParser(file.toFile())) {
            if (parser.nextToken() == null) {
                return null;
            }
            return readNode(parser, new HashMap<>());
        }
    }

    private static JsonNode readNode(YAMLParser parser, Map<String, JsonNode> anchors) throws IOException {
        if (parser.isCurrentAlias()) {
            JsonNode target = anchors.get(parser.getText());
            if (target == null) {
                throw new IOException("Unknown YAML anchor *" + parser.getText());
            }
            return target;
        }
        String anchor = parser.getCurrentAnchor();
        JsonNode node;
        if (parser.currentToken() == JsonToken.START_OBJECT) {
            ObjectNode object = MAPPER.createObjectNode();
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                String name = parser.currentName();
                parser.nextToken();
                object.set(name, readNode(parser, anchors));
            }
            node = object;
        } else if (parser.currentToken() == JsonToken.START_ARRAY) {
            ArrayNode array = MAPPER.createArrayNode();
            while (parser.nextToken() != JsonToken.END_ARRAY) {
                array.add(readNode(parser, anchors));
            }
            node = array;
        } else {
            node = parser.readValueAsTree();
        }
        if (anchor != null) {
            anchors.put(anchor, node);
        }
        return node;
    }
}
