package com.intentwise.ingestion.http;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.zip.GZIPInputStream;

/**
 * Turns raw response bytes into text.
 *
 * <p>The fetcher asks for gzip because ingestion pulls large JSON payloads and the bandwidth saving
 * is substantial, but the JDK's {@code HttpClient} does not decompress for you — it hands back the
 * compressed bytes and leaves {@code Content-Encoding} set. Decoding is therefore explicit here.
 *
 * <p>Charset comes from {@code Content-Type} when the upstream declares one, defaulting to UTF-8.
 * An unrecognised or misdeclared charset falls back to UTF-8 rather than failing the run: a
 * mangled character is recoverable, a lost page of data is not.
 */
final class ResponseBodies {

    private ResponseBodies() {
    }

    static String decode(byte[] raw, Map<String, List<String>> headers) throws IOException {
        byte[] payload = isGzipped(headers) ? gunzip(raw) : raw;
        return new String(payload, charsetOf(headers));
    }

    private static boolean isGzipped(Map<String, List<String>> headers) {
        return firstHeader(headers, "content-encoding")
                .map(v -> v.toLowerCase(Locale.ROOT).contains("gzip"))
                .orElse(false);
    }

    private static byte[] gunzip(byte[] raw) throws IOException {
        if (raw.length == 0) {
            return raw;
        }
        try (GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(raw))) {
            return in.readAllBytes();
        }
    }

    private static Charset charsetOf(Map<String, List<String>> headers) {
        return firstHeader(headers, "content-type")
                .map(ResponseBodies::parseCharset)
                .orElse(StandardCharsets.UTF_8);
    }

    private static Charset parseCharset(String contentType) {
        for (String part : contentType.split(";")) {
            String token = part.trim();
            if (token.toLowerCase(Locale.ROOT).startsWith("charset=")) {
                String name = token.substring("charset=".length()).replace("\"", "").trim();
                try {
                    return Charset.forName(name);
                } catch (IllegalArgumentException e) {
                    // Covers both UnsupportedCharsetException and IllegalCharsetNameException.
                    return StandardCharsets.UTF_8;
                }
            }
        }
        return StandardCharsets.UTF_8;
    }

    private static java.util.Optional<String> firstHeader(Map<String, List<String>> headers, String name) {
        for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
            if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(name)) {
                List<String> values = entry.getValue();
                if (values != null && !values.isEmpty()) {
                    return java.util.Optional.of(values.getFirst());
                }
            }
        }
        return java.util.Optional.empty();
    }
}
