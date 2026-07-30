package com.intentwise.ingestion.extract;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/**
 * Parses the many shapes a "when did this happen" field takes in the wild.
 *
 * <p>Formats are tried in order of specificity. The interesting case is the bare timestamp with no
 * zone — {@code 2024-03-01T10:00:00} — which is assumed to be UTC. That assumption can be wrong by
 * hours, but the alternatives are worse: using the <em>server's</em> local zone makes the
 * watermark depend on where the service happens to be deployed, and refusing to parse it discards
 * the only usable signal for incremental loading. The assumption is documented in the README and
 * paired with the configurable overlap window, which is exactly the knob for absorbing this kind of
 * skew.
 *
 * <p>Numeric values are disambiguated by magnitude: past a certain size a number can only sensibly
 * be milliseconds, since seconds-since-epoch will not reach it for another 250,000 years.
 */
public final class EventTimes {

    /** Epoch seconds beyond ~year 2286 are implausible; such values are milliseconds. */
    private static final long SECONDS_MILLIS_THRESHOLD = 10_000_000_000L;

    private static final List<Function<String, Instant>> PARSERS = List.of(
            // 2024-03-01T10:00:00Z / with offset
            text -> Instant.from(DateTimeFormatter.ISO_INSTANT.parse(text)),
            text -> OffsetDateTime.parse(text).toInstant(),
            // 2024-03-01T10:00:00 — no zone; assumed UTC, see class docs
            text -> LocalDateTime.parse(text).toInstant(ZoneOffset.UTC),
            // 2024-03-01
            text -> LocalDate.parse(text).atStartOfDay(ZoneOffset.UTC).toInstant(),
            // 2024-03-01 10:00:00 — the SQL-ish form several APIs emit
            text -> LocalDateTime.parse(text, DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))
                    .toInstant(ZoneOffset.UTC),
            // "March 1, 2024" style used by, among others, NASA's APOD feed
            text -> LocalDate.parse(text, DateTimeFormatter.ofPattern("MMMM d, yyyy", java.util.Locale.ENGLISH))
                    .atStartOfDay(ZoneOffset.UTC).toInstant()
    );

    private EventTimes() {
    }

    /** @return the parsed instant, or empty when the value is absent or in no recognised format */
    public static Optional<Instant> parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return Optional.empty();
        }
        String text = raw.trim();

        Optional<Instant> numeric = parseNumeric(text);
        if (numeric.isPresent()) {
            return numeric;
        }
        for (Function<String, Instant> parser : PARSERS) {
            try {
                return Optional.of(parser.apply(text));
            } catch (RuntimeException ignored) {
                // Covers DateTimeParseException and DateTimeException; try the next format.
            }
        }
        return Optional.empty();
    }

    private static Optional<Instant> parseNumeric(String text) {
        if (!text.chars().allMatch(Character::isDigit)) {
            return Optional.empty();
        }
        try {
            long value = Long.parseLong(text);
            return Optional.of(value >= SECONDS_MILLIS_THRESHOLD
                    ? Instant.ofEpochMilli(value)
                    : Instant.ofEpochSecond(value));
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }
}
