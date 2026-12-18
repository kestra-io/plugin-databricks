package io.kestra.plugin.databricks.cli;

import java.util.Arrays;
import java.util.stream.Collectors;

/**
 * Quotes rendered values so that {@code /bin/sh -c} reads each one as a single literal word.
 */
final class ShellQuote {
    private ShellQuote() {}

    static String quote(String value) {
        return "'" + value.replace("'", "'\\''") + "'";
    }

    /** Quotes each whitespace-separated word, so a key like {@code --output json} stays two literal arguments. */
    static String quoteWords(String value) {
        return Arrays.stream(value.trim().split("\\s+"))
            .filter(word -> !word.isEmpty())
            .map(ShellQuote::quote)
            .collect(Collectors.joining(" "));
    }
}
