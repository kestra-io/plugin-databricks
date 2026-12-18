package io.kestra.plugin.databricks.cli;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.kestra.core.utils.IdUtils;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.is;

class DatabricksCLIQuotingTest {
    @TempDir
    Path tempDir;

    @Test
    void credentialsStayLiteralInShell() throws Exception {
        var marker = tempDir.resolve("pwned");
        var host = "https://h.example.com/$(touch " + marker + ")";
        var clientId = "`touch " + marker + "`";
        var clientSecret = "it's \"q\" ; touch " + marker;

        var task = DatabricksCLI.builder()
            .id(IdUtils.create())
            .type(DatabricksCLI.class.getName())
            .build();
        var env = task.buildAuthEnv(host, null, clientId, clientSecret);

        // A stub in place of `databricks` that prints each credential on its own line, run through /bin/sh -c
        // exactly as a user command would be.
        var builder = new ProcessBuilder(
            "/bin/sh", "-c",
            "databricks() { printf '%s\\n' \"$DATABRICKS_HOST\" \"$DATABRICKS_CLIENT_ID\" \"$DATABRICKS_CLIENT_SECRET\"; }; databricks clusters list"
        ).redirectErrorStream(true).directory(tempDir.toFile());
        builder.environment().putAll(env);

        var process = builder.start();
        process.getOutputStream().close();
        var output = new String(process.getInputStream().readAllBytes());
        assertThat(process.waitFor(30, TimeUnit.SECONDS), is(true));

        assertThat(Files.exists(marker), is(false));
        assertThat(output.lines().toList(), contains(host, clientId, clientSecret));
    }

    @Test
    void tokenStaysOutOfCommandString() {
        var token = "t'k$(x)";
        var task = DatabricksCLI.builder()
            .id(IdUtils.create())
            .type(DatabricksCLI.class.getName())
            .build();

        assertThat(task.buildAuthEnv("h", token, null, null).get("DATABRICKS_TOKEN"), is(token));
    }
}
