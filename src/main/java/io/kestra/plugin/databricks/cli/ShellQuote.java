package io.kestra.plugin.databricks.cli;

/**
 * Quotes rendered values so that {@code /bin/sh -c} reads each one as a single literal word.
 */
final class ShellQuote {
    private ShellQuote() {}

    static String quote(String value) {
        return "'" + value.replace("'", "'\\''") + "'";
    }
}
