package io.kestra.plugin.databricks.cli;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.runners.TaskCommands;
import io.kestra.core.models.tasks.runners.TaskRunner;
import io.kestra.core.models.tasks.runners.TaskRunnerDetailResult;
import io.kestra.core.models.tasks.runners.TaskRunnerResult;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.core.runner.Process;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

// Runs DatabricksCLI.run() for real with a local process runner and a fake `databricks`, so it needs no Docker or credentials.
@KestraTest
class DatabricksCLIRunTest {
    @Inject
    private RunContextFactory runContextFactory;

    @TempDir
    Path tempDir;

    @Test
    void authEnvReachesTheCliAsLiteralValues() throws Exception {
        var marker = tempDir.resolve("pwned");
        var host = "https://h.example.com/$(touch " + marker + ")";
        var token = "`touch " + marker + "` it's \"q\" ; touch " + marker;

        var task = DatabricksCLI.builder()
            .id(IdUtils.create())
            .type(DatabricksCLI.class.getName())
            .taskRunner(Process.instance())
            .databricksHost(Property.ofValue(host))
            .databricksToken(Property.ofValue(token))
            .beforeCommands(Property.ofValue(List.of(
                "databricks() { printf '%s\\n' \"$DATABRICKS_HOST\" \"$DATABRICKS_TOKEN\" > env.txt; }"
            )))
            .commands(Property.ofValue(List.of("databricks clusters list")))
            .outputFiles(Property.ofValue(List.of("env.txt")))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        var output = task.run(runContext);

        try (var in = runContext.storage().getFile(output.getOutputFiles().get("env.txt"))) {
            var lines = new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList();
            assertThat(lines, contains(host, token));
        }
        assertThat(Files.exists(marker), is(false));
    }

    @Test
    void tokenIsNotInTheRenderedCommandString() throws Exception {
        var runner = new RecordingTaskRunner();
        var task = DatabricksCLI.builder()
            .id(IdUtils.create())
            .type(DatabricksCLI.class.getName())
            .taskRunner(runner)
            .databricksHost(Property.ofValue("https://h.example.com"))
            .databricksToken(Property.ofValue("super-secret-token"))
            .commands(Property.ofValue(List.of("databricks clusters list")))
            .build();

        task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of()));

        assertThat(runner.commands.toString(), not(containsString("super-secret-token")));
        assertThat(runner.commands.toString(), containsString("databricks clusters list"));
        assertThat(runner.env.get("DATABRICKS_TOKEN"), is("super-secret-token"));
    }

    public static class RecordingTaskRunner extends TaskRunner<TaskRunnerDetailResult> {
        private List<String> commands;
        private Map<String, String> env;

        public RecordingTaskRunner() {
            this.type = RecordingTaskRunner.class.getName();
        }

        @Override
        public TaskRunnerResult<TaskRunnerDetailResult> run(RunContext runContext, TaskCommands taskCommands, List<String> filesToDownload) throws Exception {
            this.commands = runContext.render(taskCommands.getCommands()).asList(String.class);
            this.env = taskCommands.getEnv();
            return new TaskRunnerResult<>(0, taskCommands.getLogConsumer());
        }
    }
}
