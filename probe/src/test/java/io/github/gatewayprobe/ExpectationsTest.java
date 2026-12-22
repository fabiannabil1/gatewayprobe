package io.github.gatewayprobe;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ExpectationsTest {
    private static final String DOC = "{\"do\":4.0,\"id\":\"p1\",\"tags\":[\"a\",\"b\"],\"s\":[{\"v\":7}],\"n\":null}";

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
        "{do: 4} | true", "{do: 4.00} | true", "{do: '4'} | false",
        "{do: {gte: 4}} | true", "{do: {gt: 4}} | false", "{do: {lte: 4}} | true", "{do: {lt: 4}} | false",
        "{do: {gt: 3, lt: 5}} | true", "{do: {gt: 3, lt: 4}} | false",
        "{id: {gt: 1}} | false", "{id: {matches: '^p\\d$'}} | true", "{id: {contains: x}} | false",
        "{tags: {contains: b}} | true", "{tags: {contains: c}} | false", "{s.0.v: 7} | true", "{s.1.v: 7} | false",
        "{n: null} | true", "{n: {exists: true}} | true", "{gone: {exists: false}} | true",
        "{gone: {ne: 1}} | false", "{do: {exists: false}} | false", "{do: {type: number}} | true"
    })
    void matches(String expected, boolean ok) throws Exception {
        var problems = Expectations.mismatches(Json.YAML.readTree(expected), Json.MAPPER.readTree(DOC));
        assertEquals(ok, problems.isEmpty(), problems.toString());
    }

    @Test
    void rejectsUnknownOperators() throws Exception {
        var typo = Json.YAML.readTree("{do: {greater: 4}}");
        assertThrows(ProbeException.class, () -> Expectations.validate(typo, "here"));
    }
}
