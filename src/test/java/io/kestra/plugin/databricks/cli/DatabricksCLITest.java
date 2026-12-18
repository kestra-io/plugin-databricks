package io.kestra.plugin.databricks.cli;

import java.util.List;
import java.util.Map;

import org.assertj.core.util.Strings;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIf;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.scripts.exec.scripts.models.ScriptOutput;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
public class DatabricksCLITest {

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    @DisabledIf(
        value = "canNotBeEnabled",
        disabledReason = "Disabled for CI/CD as requires secrets data: host, token"
    )
    void run() throws Exception {
        var databricksCLI = DatabricksCLI.builder()
            .id(IdUtils.create())
            .type(DatabricksCLI.class.getName())
            .databricksHost(Property.ofValue(getHost()))
            .databricksToken(Property.ofValue(getToken()))
            .commands(Property.ofValue(List.of("databricks clusters list")))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, databricksCLI, Map.of());

        ScriptOutput output = databricksCLI.run(runContext);

        assertThat(output.getExitCode(), is(0));
    }

    @Test
    void buildAuthEnv_patOnly() {
        var task = DatabricksCLI.builder()
            .id(IdUtils.create())
            .type(DatabricksCLI.class.getName())
            .build();

        var env = task.buildAuthEnv("https://host.databricks.com", "my-token", null, null);

        assertThat(env, hasEntry("DATABRICKS_TOKEN", "my-token"));
        assertThat(env, hasEntry("DATABRICKS_HOST", "https://host.databricks.com"));
        assertThat(env, not(hasKey("DATABRICKS_CLIENT_ID")));
        assertThat(env, not(hasKey("DATABRICKS_CLIENT_SECRET")));
    }

    @Test
    void buildAuthEnv_oauthM2m() {
        var task = DatabricksCLI.builder()
            .id(IdUtils.create())
            .type(DatabricksCLI.class.getName())
            .build();

        var env = task.buildAuthEnv("https://host.databricks.com", null, "client-id", "client-secret");

        assertThat(env, hasEntry("DATABRICKS_CLIENT_ID", "client-id"));
        assertThat(env, hasEntry("DATABRICKS_CLIENT_SECRET", "client-secret"));
        assertThat(env, hasEntry("DATABRICKS_HOST", "https://host.databricks.com"));
        assertThat(env, not(hasKey("DATABRICKS_TOKEN")));
    }

    @Test
    void buildAuthEnv_tokenTakesPrecedenceOverOauth() {
        var task = DatabricksCLI.builder()
            .id(IdUtils.create())
            .type(DatabricksCLI.class.getName())
            .build();

        var env = task.buildAuthEnv("https://host.databricks.com", "my-token", "client-id", "client-secret");

        assertThat(env, hasEntry("DATABRICKS_TOKEN", "my-token"));
        assertThat(env, not(hasKey("DATABRICKS_CLIENT_ID")));
        assertThat(env, not(hasKey("DATABRICKS_CLIENT_SECRET")));
    }

    @Test
    void buildAuthEnv_neitherThrows() {
        var task = DatabricksCLI.builder()
            .id(IdUtils.create())
            .type(DatabricksCLI.class.getName())
            .build();

        assertThrows(IllegalArgumentException.class,
            () -> task.buildAuthEnv("https://host.databricks.com", null, null, null));
    }

    protected static boolean canNotBeEnabled() {
        return Strings.isNullOrEmpty(getHost()) || Strings.isNullOrEmpty(getToken());
    }

    protected static String getHost() {
        return System.getenv("DATABRICKS_HOST");
    }

    protected static String getToken() {
        return System.getenv("DATABRICKS_TOKEN");
    }
}
