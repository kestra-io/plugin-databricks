package io.kestra.plugin.databricks.sql;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.net.URI;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TimeZone;
import java.util.function.Consumer;

import com.databricks.client.jdbc.Driver;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.Rethrow;
import io.kestra.plugin.databricks.utils.ProxySupport;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

/**
 * For more information on the JDBC drivers see <a href="https://docs.databricks.com/integrations/jdbc-odbc-bi.html#jdbc-driver">JDBC Driver</a>.
 *
 * FIXME some part are copied from the plugin-jdbc, maybe we need to find a way to avoid copying and share more stuff
 */
@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: databricks_sql_query
                namespace: company.team

                tasks:
                  - id: sql_query
                    type: io.kestra.plugin.databricks.sql.Query
                    accessToken: "{{ secret('DATABRICKS_TOKEN') }}"
                    host: <your-host>
                    httpPath: <your-httpPath>
                    sql: SELECT 1
                """
        ),
        @Example(
            title = "Run a query through an authenticated HTTP proxy.",
            full = true,
            code = """
                id: databricks_sql_query_proxy
                namespace: company.team

                tasks:
                  - id: sql_query
                    type: io.kestra.plugin.databricks.sql.Query
                    accessToken: "{{ secret('DATABRICKS_TOKEN') }}"
                    host: <your-host>
                    httpPath: <your-httpPath>
                    proxy:
                      type: HTTP
                      address: proxy.example.com
                      port: 3128
                      username: kestra
                      password: "{{ secret('PROXY_PASSWORD') }}"
                    sql: SELECT 1
                """
        )
    },
    metrics = {
        @Metric(name = "fetch.size", type = "counter", description = "Query result size")
    }
)
@Schema(
    title = "Run a SQL query on Databricks",
    description = """
        Executes a SQL statement on a Databricks cluster or SQL warehouse through the JDBC driver.
        Renders connection values and SQL from the RunContext, then streams results to internal storage as an ION text file.
        Arrow is disabled with the Databricks JDBC driver on Java 21, which may reduce fetch throughput.
        """
)
public class Query extends Task implements RunnableTask<Query.Output> {
    private static final ObjectMapper MAPPER = JacksonMapper.ofIon();

    @NotNull
    @Schema(title = "Databricks host", description = "Server hostname without protocol, e.g. adb-12345.7.azuredatabricks.net")
    @PluginProperty(group = "main")
    private Property<String> host;

    @NotNull
    @Schema(
        title = "Databricks cluster HTTP Path",
        description = "HTTP Path from the cluster connection details (Advanced options → JDBC/ODBC)."
    )
    @PluginProperty(group = "main")
    private Property<String> httpPath;

    @Schema(title = "Catalog used for the connection", description = "Sets ConnCatalog on the JDBC URL when provided")
    @PluginProperty(group = "connection")
    private Property<String> catalog;

    @Schema(title = "Schema used for the connection", description = "Sets ConnSchema on the JDBC URL when provided")
    @PluginProperty(group = "connection")
    private Property<String> schema;

    @Schema(title = "Databricks access token", description = "Personal Access Token passed as the JDBC password; render from secrets")
    @PluginProperty(secret = true, group = "connection")
    private Property<String> accessToken;

    @Schema(title = "Additional JDBC properties", description = "Optional map merged into the Databricks driver properties after authentication")
    @PluginProperty(group = "advanced")
    private Property<Map<String, String>> properties;

    @Schema(title = "HTTP proxy", description = ProxySupport.JDBC_DESCRIPTION)
    @PluginProperty(group = "connection")
    private ProxyConfiguration proxy;

    @NotNull
    @Schema(title = "SQL query to execute", description = "SQL text rendered with Flow variables before execution")
    @PluginProperty(group = "main")
    private Property<String> sql;

    @Schema(
        title = "Time zone for temporal values",
        description = "Timezone used when converting date/time columns; defaults to the worker JVM time zone"
    )
    @PluginProperty(group = "execution")
    private Property<String> timeZoneId;

    //TODO should we allow to fetch or do we design only for big data ?

    @Override
    public Output run(RunContext runContext) throws Exception {
        var url = "jdbc:databricks://" + runContext.render(host).as(String.class).orElseThrow() + ":443;HttpPath=" + runContext.render(httpPath).as(String.class).orElseThrow();
        if (catalog != null) {
            url += ";ConnCatalog=" + runContext.render(catalog).as(String.class).orElseThrow();
        }
        if (schema != null) {
            url += ";ConnSchema=" + runContext.render(schema).as(String.class).orElseThrow();
        }
        var props = new java.util.Properties();
        if (accessToken != null) {
            props.put("PWD", runContext.render(accessToken).as(String.class).orElseThrow());
        }
        var propertiesValue = runContext.render(properties).asMap(String.class, String.class);
        if (!propertiesValue.isEmpty()) {
            props.putAll(propertiesValue);
        }
        // explicit proxy wins over proxy keys from `properties`; credentials stay out of the (logged) URL
        ProxySupport.applyToJdbc(props, ProxySupport.render(runContext, proxy));

        runContext.logger().debug("Using JDBC URL: {}", url);

        DriverManager.registerDriver(new Driver());
        try (
            var connection = DriverManager.getConnection(url, props);
            var stmt = connection.createStatement()
        ) {
            String query = runContext.render(sql).as(String.class).orElseThrow();
            runContext.logger().debug("Starting query: {}", query);

            if (stmt.execute(query)) {
                try (ResultSet rs = stmt.getResultSet()) {
                    File tempFile = runContext.workingDir().createTempFile(".ion").toFile();
                    BufferedWriter fileWriter = new BufferedWriter(new FileWriter(tempFile));
                    long size = fetchToFile(stmt, rs, fileWriter, new DatabricksCellConverter(zoneId(runContext)), connection);
                    fileWriter.flush();
                    fileWriter.close();

                    runContext.metric(Counter.of("fetch.size", size));

                    return Output.builder()
                        .uri(runContext.storage().putFile(tempFile))
                        .size(size)
                        .build();
                }
            }
        }
        return null;
    }

    //FIXME duplicated with io.kestra.plugin.jdbc.AbstractJdbcQuery
    private ZoneId zoneId(RunContext runContext) throws IllegalVariableEvaluationException {
        if (this.getTimeZoneId() != null) {
            return ZoneId.of(runContext.render(this.getTimeZoneId()).as(String.class).orElseThrow());
        }

        return TimeZone.getDefault().toZoneId();
    }

    //FIXME duplicated with io.kestra.plugin.jdbc.AbstractJdbcQuery
    private long fetchToFile(Statement stmt, ResultSet rs, BufferedWriter writer, AbstractCellConverter cellConverter, Connection connection) throws SQLException, IOException {
        return fetch(
            stmt,
            rs,
            Rethrow.throwConsumer(map ->
            {
                final String s = MAPPER.writeValueAsString(map);
                writer.write(s);
                writer.write("\n");
            }),
            cellConverter,
            connection
        );
    }

    //FIXME duplicated with io.kestra.plugin.jdbc.AbstractJdbcQuery
    private long fetch(Statement stmt, ResultSet rs, Consumer<Map<String, Object>> c, AbstractCellConverter cellConverter, Connection connection) throws SQLException {
        boolean isResult;
        long count = 0;

        do {
            while (rs.next()) {
                Map<String, Object> map = mapResultSetToMap(rs, cellConverter, connection);
                c.accept(map);
                count++;
            }
            isResult = stmt.getMoreResults();
        } while (isResult);

        return count;
    }

    //FIXME duplicated with io.kestra.plugin.jdbc.AbstractJdbcQuery
    private Map<String, Object> mapResultSetToMap(ResultSet rs, AbstractCellConverter cellConverter, Connection connection) throws SQLException {
        int columnsCount = rs.getMetaData().getColumnCount();
        Map<String, Object> map = new LinkedHashMap<>();

        for (int i = 1; i <= columnsCount; i++) {
            map.put(rs.getMetaData().getColumnName(i), convertCell(i, rs, cellConverter, connection));
        }

        return map;
    }

    //FIXME duplicated with io.kestra.plugin.jdbc.AbstractJdbcQuery
    private Object convertCell(int columnIndex, ResultSet rs, AbstractCellConverter cellConverter, Connection connection) throws SQLException {
        return cellConverter.convertCell(columnIndex, rs, connection);
    }

    @SuperBuilder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Result file URI",
            description = "Internal storage URI of the ION text file containing fetched rows"
        )
        private final URI uri;

        @Schema(
            title = "Number of fetched rows"
        )
        private final Long size;
    }
}
