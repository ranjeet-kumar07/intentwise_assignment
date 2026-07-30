package com.intentwise.ingestion.extract;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class JsonCanonicalizerTest {

    private final ObjectMapper mapper = new ObjectMapper();

    private String hash(String json) throws Exception {
        return JsonCanonicalizer.hash(mapper.readTree(json));
    }

    @Test
    @DisplayName("key order does not change the hash")
    void keyOrderIrrelevant() throws Exception {
        // The bug this prevents: an upstream serialising from a hash map reorders its keys between
        // responses, every record looks modified, and each incremental run rewrites the entire
        // table while reporting a large and entirely fictional change count.
        assertThat(hash("{\"a\":1,\"b\":2}")).isEqualTo(hash("{\"b\":2,\"a\":1}"));
    }

    @Test
    @DisplayName("nested key order does not change the hash either")
    void nestedKeyOrder() throws Exception {
        assertThat(hash("{\"outer\":{\"x\":1,\"y\":[{\"p\":1,\"q\":2}]}}"))
                .isEqualTo(hash("{\"outer\":{\"y\":[{\"q\":2,\"p\":1}],\"x\":1}}"));
    }

    @Test
    @DisplayName("array order DOES change the hash, because it is semantically meaningful")
    void arrayOrderMatters() throws Exception {
        assertThat(hash("{\"a\":[1,2,3]}")).isNotEqualTo(hash("{\"a\":[3,2,1]}"));
    }

    @Test
    @DisplayName("whitespace between tokens does not change the hash")
    void whitespaceIrrelevant() throws Exception {
        assertThat(hash("{\"a\":1}")).isEqualTo(hash("{  \"a\" :   1  }"));
    }

    @Test
    @DisplayName("a changed value changes the hash")
    void valueChangeDetected() throws Exception {
        assertThat(hash("{\"a\":1}")).isNotEqualTo(hash("{\"a\":2}"));
    }

    @Test
    @DisplayName("null and absent are different documents")
    void nullVersusAbsent() throws Exception {
        assertThat(hash("{\"a\":1,\"b\":null}")).isNotEqualTo(hash("{\"a\":1}"));
    }

    @Test
    @DisplayName("strings needing escapes round-trip into a stable hash")
    void escaping() throws Exception {
        assertThat(hash("{\"a\":\"line\\nbreak\\\"quote\"}"))
                .isEqualTo(hash("{\"a\":\"line\\nbreak\\\"quote\"}"));
        // Distinct strings must not collide through sloppy escaping.
        assertThat(hash("{\"a\":\"x\",\"b\":\"y\"}")).isNotEqualTo(hash("{\"a\":\"x\\\",\\\"b\\\":\\\"y\"}"));
    }
}
