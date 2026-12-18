package io.kestra.plugin.databricks.cli;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.is;

@KestraTest
class DatabricksSQLCLIQuotingTest {
    @Inject
    private RunContextFactory runContextFactory;

    @TempDir
    Path tempDir;

    @Test
    void shellMetacharactersStayLiteral() throws Exception {
        var marker = tempDir.resolve("pwned");
        var query = "SELECT '$(touch " + marker + ")' || `touch " + marker + "` || \"x\" ; touch " + marker;
        var optionValue = "$(touch " + marker + ") it's \"q\"";

        var task = DatabricksSQLCLI.builder()
            .id(IdUtils.create())
            .type(DatabricksSQLCLI.class.getName())
            .host(Property.ofValue("host.example.com; touch " + marker))
            .token(Property.ofValue("tok"))
            .httpPath(Property.ofValue("/sql/1.0/$(touch " + marker + ")"))
            .commands(Property.ofValue(List.of(query, "SELECT 2")))
            .options(Property.ofValue(Map.of("--output", optionValue)))
            .build();

        // the token is expanded from the env by the shell: set it so the test does not depend on the machine env
        var commands = task.getDatabricksCommand(TestsUtils.mockRunContext(runContextFactory, task, Map.of()));
        assertThat(commands.size(), is(1));
        var script = "printf '%s\\n'" + commands.getFirst().substring("dbsqlcli".length());

        var processBuilder = new ProcessBuilder("/bin/sh", "-c", script)
            .redirectErrorStream(true)
            .directory(tempDir.toFile());
        processBuilder.environment().put("DATABRICKS_TOKEN", "env-token");
        var process = processBuilder.start();
        process.getOutputStream().close();
        var output = new String(process.getInputStream().readAllBytes());
        assertThat(process.waitFor(30, TimeUnit.SECONDS), is(true));

        assertThat(Files.exists(marker), is(false));
        assertThat(
            output.lines().toList(),
            contains(
                "--hostname",
                "host.example.com; touch " + marker,
                "--access-token",
                "env-token",
                "--http-path",
                "/sql/1.0/$(touch " + marker + ")",
                "-e",
                query,
                "-e",
                "SELECT 2",
                "--output",
                optionValue
            )
        );
    }

    @Test
    void quoteEscapesSingleQuotes() {
        assertThat(ShellQuote.quote("it's"), is("'it'\\''s'"));
    }
}
