package io.kestra.plugin.databricks.zerobus;

import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpHeaders;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;

import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.http.client.HttpClientResponseException;
import io.kestra.core.http.client.configurations.HttpConfiguration;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.plugin.databricks.AbstractTask;
import io.kestra.plugin.databricks.utils.ProxySupport;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Plugin(
    examples = {
        @Example(title = "Push inline records to a Databricks Delta table", full = true, code = """
            id: write_inline_records_to_databricks
            namespace: company.team

            tasks:
              - id: write_records
                type: io.kestra.plugin.databricks.zerobus.WriteRecords
                host: "{{ secret('DATABRICKS_HOST') }}"
                authentication:
                  clientId: "{{ secret('DATABRICKS_CLIENT_ID') }}"
                  clientSecret: "{{ secret('DATABRICKS_CLIENT_SECRET') }}"
                workspaceId: "{{ secret('DATABRICKS_WORKSPACE_ID') }}"
                region: us-east-1
                catalog: main
                schema: events
                table: user_events
                records:
                  - userId: usr_001
                    event: page_view
                  - userId: usr_002
                    event: purchase
            """),
        @Example(title = "Push records from an internal storage file (Ion or JSON-lines)", full = true, code = """
            id: write_file_to_databricks
            namespace: company.team

            inputs:
              - id: events_file
                type: FILE

            tasks:
              - id: write_records
                type: io.kestra.plugin.databricks.zerobus.WriteRecords
                host: "{{ secret('DATABRICKS_HOST') }}"
                authentication:
                  clientId: "{{ secret('DATABRICKS_CLIENT_ID') }}"
                  clientSecret: "{{ secret('DATABRICKS_CLIENT_SECRET') }}"
                workspaceId: "{{ secret('DATABRICKS_WORKSPACE_ID') }}"
                region: us-east-1
                catalog: main
                schema: events
                table: raw_events
                from: "{{ inputs.events_file }}"
            """)
    },
    metrics = {
        @Metric(name = "records.count", type = "counter", description = "Number of records pushed to Zerobus Ingest")
    }
)
@Schema(
    title = "Push data directly into a Unity Catalog Delta table via Zerobus Ingest",
    description = """
        This task sends data to a Databricks Delta table via the push-based Zerobus Ingest REST API.

        It supports at-least-once delivery. If a task is retried after a partial failure, records that were already
        successfully accepted in previous chunks will be sent again and may be duplicated in the target table.
        Kestra's HTTP client may retry a failed request once on a server error, so with at-least-once delivery a chunk can be written twice.

        The task authenticates using either OAuth client credentials or a Personal Access Token (PAT).
        An OAuth token is refreshed shortly before it expires, and a 401 on the ingest call triggers one refresh and one retry of that chunk. A PAT is never refreshed or retried.
        **Note**: Databricks documents short-lived OAuth tokens from a service principal as the only authentication for Zerobus Ingest. A PAT is sent as a Bearer token but has not been verified against Zerobus; prefer OAuth client credentials.
        The `host` property is required when using OAuth authentication. The default endpoint domain follows host: `azuredatabricks.net` for Azure, `gcp.databricks.com` for GCP, `cloud.databricks.com` otherwise.

        Records are sent in chunks, bounded by conservative assumptions since the API docs do not specify a per-request limit.

        **Note**: The inherited properties `configFile` and `accountId` are ignored by this task, and `AbstractTask` environment variable fallbacks are not honoured.
        """
)
public class WriteRecords extends AbstractTask implements RunnableTask<WriteRecords.Output> {
    private static final String UNSUPPORTED_AUTH_MSG = "Zerobus Ingest REST requires either a personal access token (authentication.token) or OAuth client credentials (authentication.clientId + authentication.clientSecret). Other authentication types are not supported.";

    static final int MAX_RECORDS_PER_CHUNK = 500;
    static final int MAX_BYTES_PER_CHUNK = 4 * 1024 * 1024; // 4 MB
    static final long TOKEN_REFRESH_MARGIN_SECONDS = 60;

    @NotNull
    @Schema(title = "Unity Catalog catalog name")
    @PluginProperty(group = "main")
    private Property<String> catalog;

    @NotNull
    @Schema(title = "Schema (database) name")
    @PluginProperty(group = "main")
    private Property<String> schema;

    @NotNull
    @Schema(title = "Target Delta table name")
    @PluginProperty(group = "main")
    private Property<String> table;

    @Schema(title = "Numeric workspace ID", description = """
        Used to build the Zerobus endpoint and OAuth resource parameter.""")
    @PluginProperty(group = "connection")
    private Property<String> workspaceId;

    @Schema(
        title = "Cloud region",
        description = """
            Cloud region used to build the default Zerobus endpoint, for example us-west-2 on AWS, eastus on Azure or us-east1 on GCP. Ignored when 'endpoint' is set. Required when 'endpoint' is not set."""
    )
    @PluginProperty(group = "connection")
    private Property<String> region;

    @Schema(title = "Zerobus endpoint URL override", description = """
        Replaces the computed Zerobus URL (`https://<workspaceId>.zerobus.<region>.<cloud domain>`). Use it for private connectivity, a proxy or tests.""")
    @PluginProperty(group = "connection")
    private Property<String> endpoint;

    @Schema(title = "Inline records", description = """
        List of JSON objects. Mutually exclusive with 'from'.""")
    @PluginProperty(group = "main")
    private Property<List<Map<String, Object>>> records;

    @Schema(
        title = "Internal storage URI",
        description = """
            URI of an Ion or JSON-lines file in Kestra internal storage. Each record must be one object; a single JSON array is not supported. Mutually exclusive with 'records'."""
    )
    @PluginProperty(internalStorageURI = true, group = "main")
    private Property<String> from;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var hasRecords = this.records != null;
        var hasFrom = this.from != null;

        if (hasRecords == hasFrom) {
            if (hasRecords) {
                throw new IllegalArgumentException("Set either 'records' or 'from', not both.");
            } else {
                throw new IllegalArgumentException(
                    "Set 'records' for inline data or 'from' for a Kestra internal storage URI."
                );
            }
        }

        var rEndpoint = runContext.render(this.endpoint).as(String.class).orElse(null);
        var rRegion = runContext.render(this.region).as(String.class).orElse(null);
        var rWorkspaceId = runContext.render(this.workspaceId).as(String.class).orElse(null);

        if (rEndpoint == null && rRegion == null) {
            throw new IllegalArgumentException(
                "Either 'endpoint' or 'region' must be set to determine the Zerobus Ingest server."
            );
        }

        var rCatalog = runContext.render(this.catalog).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("catalog must be provided"));
        var rSchema = runContext.render(this.schema).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("schema must be provided"));
        var rTable = runContext.render(this.table).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("table must be provided"));
        var rHost = this.getHost() != null ? runContext.render(this.getHost()).as(String.class).orElse(null)
            : null;
        validateAuthentication(runContext, rWorkspaceId, rHost);
        // fail fast on a misconfigured proxy (e.g. type left as DIRECT) rather than silently going direct
        ProxySupport.render(runContext, this.getProxy());

        if (rEndpoint == null && rWorkspaceId == null) {
            throw new IllegalArgumentException("workspaceId is required when endpoint is not set.");
        }

        var ingestUrl = buildIngestUrl(
            rEndpoint, rHost, rWorkspaceId, rRegion, rCatalog,
            rSchema, rTable
        );

        var totalAcceptedCount = new AtomicLong(0);
        try (
            var httpClient = HttpClient.builder()
                .runContext(runContext)
                .configuration(HttpConfiguration.builder().proxy(this.getProxy()).build())
                .build()
        ) {

            var chunk = new ArrayList<Map<String, Object>>();
            var currentChunkBytes = 0;
            TokenHolder tokenHolder = null;

            @SuppressWarnings({ "unchecked", "rawtypes" })
            List<Map<String, Object>> recordsList = hasRecords
                ? (List) runContext.render(this.records).asList(Map.class)
                : null;

            InputStream inputStream = null;
            JsonParser parser = null;
            MappingIterator<Map<String, Object>> iterator = null;
            try {
                if (!hasRecords) {
                    var rFrom = runContext.render(this.from).as(String.class)
                        .orElseThrow(() -> new IllegalArgumentException("from must be provided"));
                    inputStream = runContext.storage().getFile(URI.create(rFrom));
                    parser = JacksonMapper.ofIon().getFactory().createParser(inputStream);
                    var first = parser.nextToken();
                    if (first == JsonToken.START_ARRAY) {
                        throw new IllegalArgumentException("'from' must contain one record per line (Ion or JSON lines), not a single JSON array.");
                    }
                    iterator = JacksonMapper.ofIon().readerFor(new TypeReference<Map<String, Object>>() {
                    }).readValues(parser);
                }

                var inlineIndex = 0;
                var recordOrdinal = 0;
                while (true) {
                    Map<String, Object> record = null;
                    if (hasRecords) {
                        if (inlineIndex < recordsList.size()) {
                            recordOrdinal++;
                            var listElement = recordsList.get(inlineIndex++);
                            if (listElement == null) {
                                throw new IllegalStateException("Record " + recordOrdinal + " is not an object.");
                            }
                            record = listElement;
                        }
                    } else {
                        recordOrdinal++;
                        var hasNext = false;
                        try {
                            hasNext = iterator.hasNextValue();
                        } catch (Exception e) {
                            throw new IllegalStateException("Failed to parse record " + recordOrdinal + ": " + e.getMessage(), e);
                        }
                        if (hasNext) {
                            Map<String, Object> mapObj;
                            try {
                                mapObj = iterator.nextValue();
                            } catch (MismatchedInputException e) {
                                throw new IllegalStateException("Record " + recordOrdinal + " is not an object.");
                            } catch (Exception e) {
                                throw new IllegalStateException("Failed to parse record " + recordOrdinal + ": " + e.getMessage(), e);
                            }
                            if (mapObj == null) {
                                throw new IllegalStateException("Record " + recordOrdinal + " is not an object.");
                            }
                            @SuppressWarnings("unchecked")
                            var castedRecord = (Map<String, Object>) convertIonValues(mapObj);
                            record = castedRecord;
                        }
                    }

                    if (record == null) {
                        break;
                    }

                    var recordBytes = JacksonMapper.ofJson().writeValueAsBytes(record);

                    if (
                        !chunk.isEmpty() && (chunk.size() >= MAX_RECORDS_PER_CHUNK
                            || currentChunkBytes + recordBytes.length > MAX_BYTES_PER_CHUNK)
                    ) {
                        tokenHolder = getOrRefreshBearerToken(tokenHolder, runContext, rWorkspaceId, rCatalog, rSchema, rTable, rHost);
                        sendChunkWithRetry(
                            httpClient, ingestUrl, tokenHolder, chunk, rCatalog, rSchema,
                            rTable, totalAcceptedCount, runContext, rHost, rWorkspaceId
                        );
                        chunk.clear();
                        currentChunkBytes = 0;
                    }

                    chunk.add(record);
                    currentChunkBytes += recordBytes.length;
                }

                if (!chunk.isEmpty()) {
                    tokenHolder = getOrRefreshBearerToken(tokenHolder, runContext, rWorkspaceId, rCatalog, rSchema, rTable, rHost);
                    sendChunkWithRetry(
                        httpClient, ingestUrl, tokenHolder, chunk, rCatalog, rSchema,
                        rTable, totalAcceptedCount, runContext, rHost, rWorkspaceId
                    );
                }
            } finally {
                if (iterator != null) {
                    iterator.close();
                }
                if (parser != null) {
                    parser.close();
                }
                if (inputStream != null) {
                    inputStream.close();
                }
            }
        } finally {
            runContext.metric(Counter.of("records.count", totalAcceptedCount.get()));
        }

        return Output.builder().recordsCount(totalAcceptedCount.get()).build();
    }

    private void sendChunkWithRetry(HttpClient httpClient, String url, TokenHolder tokenHolder,
        List<Map<String, Object>> chunk, String catalog, String schema, String table, AtomicLong alreadyAccepted,
        RunContext runContext, String host, String workspaceId) throws Exception {
        try {
            sendChunk(httpClient, url, tokenHolder.getToken(), chunk, catalog, schema, table, alreadyAccepted);
        } catch (HttpClientResponseException e) {
            var status = e.getResponse() != null ? e.getResponse().getStatus().getCode() : 500;
            if (status == 401 && !tokenHolder.isPat()) {
                refreshOAuthToken(tokenHolder, runContext, host, workspaceId, catalog, schema, table);
                try {
                    sendChunk(httpClient, url, tokenHolder.getToken(), chunk, catalog, schema, table, alreadyAccepted);
                } catch (HttpClientResponseException retryEx) {
                    var retryStatus = retryEx.getResponse() != null ? retryEx.getResponse().getStatus().getCode() : 500;
                    if (retryStatus == 401) {
                        throw new IllegalStateException(
                            String.format(
                                "Zerobus Ingest returned a 401 Unauthorized even after refreshing the OAuth token. %d records in prior chunks were already accepted (at-least-once delivery).",
                                alreadyAccepted.get()
                            ), retryEx
                        );
                    }
                    throw mapSendChunkException(retryEx, catalog, schema, table, alreadyAccepted);
                }
            } else {
                throw mapSendChunkException(e, catalog, schema, table, alreadyAccepted);
            }
        }
    }

    private void sendChunk(HttpClient httpClient, String url, String token, List<Map<String, Object>> chunk,
        String catalog, String schema, String table, AtomicLong alreadyAccepted) throws Exception {
        var request = HttpRequest.builder()
            .uri(URI.create(url))
            .method("POST")
            .body(HttpRequest.JsonRequestBody.of(chunk))
            .headers(
                HttpHeaders.of(
                    Map.of(
                        "Authorization", List.of("Bearer " + token)
                    ),
                    (a, b) -> true
                )
            )
            .build();

        httpClient.request(request, String.class);
        alreadyAccepted.addAndGet(chunk.size());
    }

    private IllegalStateException mapSendChunkException(HttpClientResponseException e, String catalog, String schema,
        String table, AtomicLong alreadyAccepted) {
        var status = e.getResponse() != null ? e.getResponse().getStatus().getCode() : 500;
        var body = readHttpErrorBody(e);

        if (status >= 400 && status < 500) {
            var advice = (status == 403 || status == 404) ? String.format(
                " Check that the table '%s.%s.%s' exists and that the service principal has the Workspace access entitlement, USE CATALOG and USE SCHEMA (or ALL PRIVILEGES on the catalog or schema), and SELECT and MODIFY (or ALL PRIVILEGES) on the table.",
                catalog, schema, table
            ) : "";
            return new IllegalStateException(
                String.format(
                    "Zerobus Ingest rejected the request (HTTP %d): %s.%s %d records in prior chunks were already accepted (at-least-once delivery).",
                    status, truncate(body), advice,
                    alreadyAccepted.get()
                ),
                e
            );
        } else {
            return new IllegalStateException(
                String.format(
                    "Zerobus Ingest returned a server error (HTTP %d): %s. The request may be retried. %d records in prior chunks were already accepted (at-least-once delivery).",
                    status,
                    truncate(body), alreadyAccepted.get()
                ),
                e
            );
        }
    }

    private void refreshOAuthToken(TokenHolder tokenHolder, RunContext runContext, String host, String workspaceId,
        String catalog, String schema, String table) throws Exception {
        var rClientId = runContext.render(getAuthentication().getClientId()).as(String.class).orElseThrow(() -> new IllegalArgumentException("clientId must be provided"));
        var rClientSecret = runContext.render(getAuthentication().getClientSecret()).as(String.class).orElseThrow(() -> new IllegalArgumentException("clientSecret must be provided"));
        var refreshed = fetchOAuthToken(
            runContext, getProxy(), host, workspaceId, rClientId, rClientSecret, catalog, schema, table
        );
        tokenHolder.update(refreshed.accessToken, refreshed.expiresIn);
    }

    private TokenHolder getOrRefreshBearerToken(TokenHolder currentHolder, RunContext runContext, String workspaceId,
        String catalog, String schema, String table, String host) throws Exception {
        if (currentHolder == null) {
            return resolveBearerToken(runContext, workspaceId, catalog, schema, table);
        } else if (currentHolder.needsRefresh()) {
            refreshOAuthToken(currentHolder, runContext, host, workspaceId, catalog, schema, table);
        }
        return currentHolder;
    }

    private void validateAuthentication(RunContext runContext, String rWorkspaceId, String rHost)
        throws Exception {
        if (this.getAuthentication() != null) {
            var rToken = runContext.render(this.getAuthentication().getToken()).as(String.class).orElse(null);
            var rClientId = runContext.render(this.getAuthentication().getClientId()).as(String.class).orElse(null);
            var rClientSecret = runContext.render(this.getAuthentication().getClientSecret()).as(String.class)
                .orElse(null);

            if (rToken != null) {
                return;
            } else if (rClientId != null && rClientSecret != null) {
                if (rWorkspaceId == null) {
                    throw new IllegalArgumentException("workspaceId is required when using OAuth authentication.");
                }
                if (rHost == null) {
                    throw new IllegalArgumentException("host is required when using OAuth authentication.");
                }
                return;
            }
        }
        throw new IllegalArgumentException(UNSUPPORTED_AUTH_MSG);
    }

    private TokenHolder resolveBearerToken(RunContext runContext, String rWorkspaceId, String rCatalog,
        String rSchema, String rTable) throws Exception {
        var rToken = runContext.render(this.getAuthentication().getToken()).as(String.class).orElse(null);
        if (rToken != null) {
            return new TokenHolder(rToken, true, 0);
        }

        var rClientId = runContext.render(this.getAuthentication().getClientId()).as(String.class).orElseThrow(() -> new IllegalArgumentException("clientId must be provided"));
        var rClientSecret = runContext.render(this.getAuthentication().getClientSecret()).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("clientSecret must be provided"));
        var rHost = runContext.render(this.getHost()).as(String.class).orElseThrow(() -> new IllegalArgumentException("host must be provided"));

        var oauthToken = fetchOAuthToken(
            runContext, getProxy(), rHost, rWorkspaceId, rClientId, rClientSecret,
            rCatalog, rSchema, rTable
        );
        return new TokenHolder(oauthToken.accessToken, false, oauthToken.expiresIn);
    }

    static OAuthToken fetchOAuthToken(RunContext runContext, ProxyConfiguration proxy, String host, String workspaceId, String clientId, String clientSecret, String catalog, String schema, String table)
        throws Exception {
        var cleanHost = host.endsWith("/") ? host.substring(0, host.length() - 1) : host;
        var tokenUrl = cleanHost + "/oidc/v1/token";

        var authDetails = List.of(
            Map.of("type", "unity_catalog_privileges", "privileges", List.of("USE CATALOG"), "object_type", "CATALOG", "object_full_path", catalog),
            Map.of("type", "unity_catalog_privileges", "privileges", List.of("USE SCHEMA"), "object_type", "SCHEMA", "object_full_path", catalog + "." + schema),
            Map.of(
                "type", "unity_catalog_privileges",
                "privileges", List.of("SELECT", "MODIFY"),
                "object_type", "TABLE",
                "object_full_path", catalog + "." + schema + "." + table,
                "operations", List.of("zerobuswrite")
            )
        );

        var authDetailsJson = JacksonMapper.ofJson().writeValueAsString(authDetails);

        Map<String, Object> formParams = Map.of(
            "grant_type", "client_credentials",
            "scope", "all-apis",
            "resource", "api://databricks/workspaces/" + workspaceId + "/zerobusDirectWriteApi",
            "authorization_details", authDetailsJson
        );

        var basicAuth = "Basic " + Base64.getEncoder().encodeToString((clientId + ":" + clientSecret).getBytes(StandardCharsets.UTF_8));

        try (
            var httpClient = HttpClient.builder()
                .runContext(runContext)
                .configuration(HttpConfiguration.builder().proxy(proxy).build())
                .build()
        ) {

            var request = HttpRequest.builder()
                .uri(URI.create(tokenUrl))
                .method("POST")
                .body(HttpRequest.UrlEncodedRequestBody.of(formParams))
                .headers(
                    HttpHeaders.of(
                        Map.of(
                            "Authorization", List.of(basicAuth)
                        ), (a, b) -> true
                    )
                )
                .build();

            var response = httpClient.request(request, String.class);

            var responseBody = response.getBody();
            if (responseBody == null || responseBody.isBlank()) {
                throw new IllegalStateException(
                    "Failed to obtain an OAuth token from " + tokenUrl
                        + " (HTTP 200): empty response body. Check host."
                );
            }

            Map<String, Object> body;
            try {
                body = JacksonMapper.ofJson().readValue(responseBody, new TypeReference<>() {
                });
            } catch (Exception e) {
                throw new IllegalStateException(
                    "Failed to obtain an OAuth token from " + tokenUrl
                        + " (HTTP 200): the response is not valid JSON. Check host."
                );
            }

            if (body == null) {
                throw new IllegalStateException(
                    "Failed to obtain an OAuth token from " + tokenUrl
                        + " (HTTP 200): the response is not a JSON object. Check host."
                );
            }

            long expiresIn = 3600;
            if (body.containsKey("expires_in")) {
                var exp = body.get("expires_in");
                if (exp instanceof Number) {
                    expiresIn = ((Number) exp).longValue();
                } else if (exp instanceof String) {
                    try {
                        expiresIn = Long.parseLong((String) exp);
                    } catch (NumberFormatException ignored) {
                    }
                }
            }

            if (body.containsKey("access_token")) {
                var tokenObj = body.get("access_token");
                if (tokenObj instanceof String) {
                    return new OAuthToken((String) tokenObj, expiresIn);
                } else {
                    throw new IllegalStateException(
                        "Failed to obtain an OAuth token from " + tokenUrl
                            + " (HTTP 200). access_token in response is not a string."
                    );
                }
            } else {
                throw new IllegalStateException(
                    "Failed to obtain an OAuth token from " + tokenUrl
                        + " (HTTP 200). access_token missing in response."
                );
            }
        } catch (HttpClientResponseException e) {
            var status = e.getResponse() != null ? e.getResponse().getStatus().getCode() : 500;
            var body = readHttpErrorBody(e);
            var advice = status == 403
                ? String.format("Check that the service principal has the Workspace access entitlement USE CATALOG and USE SCHEMA, and SELECT and MODIFY (or ALL PRIVILEGES) on the table '%s.%s.%s'.", catalog, schema, table)
                : "Check clientId and clientSecret.";
            throw new IllegalStateException(String.format("Failed to obtain an OAuth token from %s (HTTP %d): %s. %s", tokenUrl, status, truncate(body), advice));
        }
    }

    static String zerobusDomain(String host) {
        if (host == null || host.isBlank()) {
            return "cloud.databricks.com";
        }
        try {
            var trimmed = host.trim();
            var hostToParse = trimmed.contains("://") ? trimmed : "https://" + trimmed;
            var uri = URI.create(hostToParse);
            var hostname = uri.getHost();
            if (hostname == null) {
                return "cloud.databricks.com";
            }
            var lower = hostname.toLowerCase(Locale.ROOT);
            if (lower.endsWith("azuredatabricks.net")) {
                return "azuredatabricks.net";
            }
            if (lower.endsWith("gcp.databricks.com")) {
                return "gcp.databricks.com";
            }
            return "cloud.databricks.com";
        } catch (Exception e) {
            return "cloud.databricks.com";
        }
    }

    static String buildIngestUrl(String endpoint, String host, String workspaceId, String region, String catalog, String schema, String table) {
        var base = endpoint != null ? (endpoint.endsWith("/") ? endpoint.substring(0, endpoint.length() - 1) : endpoint)
            : "https://" + workspaceId + ".zerobus." + region + "." + zerobusDomain(host);
        return base + "/zerobus/v1/tables/" + encode(catalog) + "." + encode(schema) + "." + encode(table) + "/insert";
    }

    static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String readHttpErrorBody(HttpClientResponseException e) {
        if (e.getResponse() != null && e.getResponse().getBody() != null) {
            var rawBody = e.getResponse().getBody();
            if (rawBody instanceof byte[]) {
                return new String((byte[]) rawBody, StandardCharsets.UTF_8);
            } else {
                return rawBody.toString();
            }
        }
        return "";
    }

    private static String truncate(String body) {

        if (body == null)
            return "";
        return body.length() > 500 ? body.substring(0, 500) + "..." : body;
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "Records count", description = """
            Total number of records successfully sent to Zerobus Ingest""")
        private final long recordsCount;
    }

    static class TokenHolder {
        private String token;
        private final boolean isPat;
        private long expiresAt;

        TokenHolder(String token, boolean isPat, long expiresIn) {
            this.token = token;
            this.isPat = isPat;
            this.expiresAt = isPat ? Long.MAX_VALUE : (System.currentTimeMillis() + expiresIn * 1000);
        }

        boolean needsRefresh() {
            return !isPat && System.currentTimeMillis() >= (expiresAt - TOKEN_REFRESH_MARGIN_SECONDS * 1000);
        }

        void update(String token, long expiresIn) {
            this.token = token;
            this.expiresAt = System.currentTimeMillis() + expiresIn * 1000;
        }

        String getToken() {
            return token;
        }

        boolean isPat() {
            return isPat;
        }
    }

    static class OAuthToken {
        final String accessToken;
        final long expiresIn;

        OAuthToken(String accessToken, long expiresIn) {
            this.accessToken = accessToken;
            this.expiresIn = expiresIn;
        }
    }

    // Ion timestamps are converted to ISO-8601 strings and the class is matched by name to avoid a compile dependency on ion-java.
    private static Object convertIonValues(Object value) {
        if (value instanceof Map) {
            @SuppressWarnings("unchecked")
            var map = (Map<String, Object>) value;
            map.replaceAll((k, v) -> convertIonValues(v));
            return map;
        } else if (value instanceof List) {
            @SuppressWarnings("unchecked")
            var list = (List<Object>) value;
            list.replaceAll(v -> convertIonValues(v));
            return list;
        } else if (value != null && "com.amazon.ion.Timestamp".equals(value.getClass().getName())) {
            return value.toString();
        }
        return value;
    }
}
