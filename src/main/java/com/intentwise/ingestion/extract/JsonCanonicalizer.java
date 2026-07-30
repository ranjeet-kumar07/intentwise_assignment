package com.intentwise.ingestion.extract;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;

/**
 * Produces a stable fingerprint for a JSON document.
 *
 * <p>Object keys are sorted recursively before serialising. Without that, an upstream that reorders
 * its JSON keys between responses — which is entirely legal, and something frameworks that
 * serialise from hash maps do routinely — would produce a different hash for a byte-different but
 * semantically identical record. Every such record would then look updated, and every incremental
 * run would rewrite the entire table while reporting a large, meaningless change count.
 *
 * <p>Array order is preserved: in JSON, array order is meaningful, so two differently-ordered
 * arrays really are different documents.
 */
public final class JsonCanonicalizer {

    private JsonCanonicalizer() {
    }

    /** @return lower-case hex SHA-256 of the canonical form of {@code node} */
    public static String hash(JsonNode node) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] bytes = canonicalize(node).getBytes(StandardCharsets.UTF_8);
            return HexFormat.of().formatHex(digest.digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by the JVM spec but was unavailable", e);
        }
    }

    /**
     * Serialises with object keys sorted at every level.
     *
     * <p>Written by hand rather than with {@code ORDER_MAP_ENTRIES_BY_KEYS}, which only affects
     * {@code Map} serialisation and does nothing for the {@code ObjectNode} trees these records are
     * parsed into.
     */
    public static String canonicalize(JsonNode node) {
        StringBuilder out = new StringBuilder();
        write(node, out);
        return out.toString();
    }

    private static void write(JsonNode node, StringBuilder out) {
        if (node == null || node.isNull()) {
            out.append("null");
            return;
        }
        if (node.isObject()) {
            ObjectNode object = (ObjectNode) node;
            List<String> names = new ArrayList<>();
            object.fieldNames().forEachRemaining(names::add);
            Collections.sort(names);
            out.append('{');
            for (int i = 0; i < names.size(); i++) {
                if (i > 0) {
                    out.append(',');
                }
                writeString(names.get(i), out);
                out.append(':');
                write(object.get(names.get(i)), out);
            }
            out.append('}');
            return;
        }
        if (node.isArray()) {
            ArrayNode array = (ArrayNode) node;
            out.append('[');
            for (int i = 0; i < array.size(); i++) {
                if (i > 0) {
                    out.append(',');
                }
                write(array.get(i), out);
            }
            out.append(']');
            return;
        }
        if (node.isTextual()) {
            writeString(node.textValue(), out);
            return;
        }
        // Numbers, booleans: asText() gives the literal form as parsed, which is what we want to
        // fingerprint — 1.0 and 1 are different documents even though they compare equal.
        out.append(node.asText());
    }

    private static void writeString(String value, StringBuilder out) {
        out.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }

    /** SHA-256 of arbitrary text, for composite natural keys. */
    public static String hashText(String text) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
