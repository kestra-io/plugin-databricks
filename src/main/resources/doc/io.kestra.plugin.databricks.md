# How to use the Databricks plugin

Run jobs, manage clusters, execute SQL, ask Genie, govern Unity Catalog, and move files on Databricks from Kestra flows.

## Authentication

Set `host` to your Databricks workspace URL and configure `authentication` with the appropriate credential type. For personal access token auth, set `authentication.token`. For OAuth M2M, set `authentication.clientId` and `authentication.clientSecret`. For Azure-hosted workspaces, use `authentication.azureClientId`, `authentication.azureClientSecret`, and `authentication.azureTenantId`. Alternatively, point `configFile` to a Databricks CLI configuration file. Store all secrets in [secrets](https://kestra.io/docs/concepts/secret) and set connection properties on each task.

## Proxy

Tasks and triggers that call the Databricks API or the SQL warehouse accept an optional `proxy` property. Set `type: HTTP` explicitly (the default `DIRECT` is rejected when an `address` is set), plus `address` and `port`. Add `username` and `password` for Basic proxy authentication and keep the password in a [secret](https://kestra.io/docs/concepts/secret).

```yaml
proxy:
  type: HTTP
  address: proxy.example.com
  port: 3128
  username: kestra
  password: "{{ secret('PROXY_PASSWORD') }}"
```

Only HTTP proxies with Basic authentication are supported. Not proxied: the Lakebase PostgreSQL connection (only its Databricks API calls are), Google Cloud authentication, the CLI-based authentication types (`azure-cli`, `databricks-cli`), and the CLI tasks (`cli.DatabricksCLI`, `cli.DatabricksSQLCLI`), which read `HTTPS_PROXY` from `env` instead.

## Tasks

`job.CreateJob` creates a Databricks job — set `jobName` and `jobTasks` (a list of task settings). `job.SubmitRun` submits a one-off run without creating a persistent job — set `runName` and `runTasks`. Both accept `waitForCompletion` to block until the run finishes. Each task entry supports multiple execution types: `NotebookTaskSetting` (`notebookPath`), `SparkPythonTaskSetting` (`pythonFile`), `SparkJarTaskSetting` (`jarUri`, `mainClassName`), `PythonWheelTaskSetting`, `PipelineTaskSetting` (`pipelineId`), and `RunJobTaskSetting` (`jobId`); `SqlTaskSetting` (`warehouseId`, `queryId`) and `DbtTaskSetting` (`commands`, `warehouseId`) are available on `CreateJob` only. Attach libraries to any task via a `libraries` list (JAR, PyPI, Maven, CRAN, wheel, or egg).

`cluster.CreateCluster` provisions a cluster — set `clusterName` and `sparkVersion` (required), and optionally `nodeTypeId`. Use `numWorkers` for a fixed size or `minWorkers`/`maxWorkers` for autoscaling. Set `autoTerminationMinutes` to terminate idle clusters automatically. `cluster.DeleteCluster` removes a cluster by `clusterId`.

`job.SubmitRun` always attaches a Databricks idempotency token derived from the Kestra task run id, so a worker-loss resubmit adopts the already in-flight or already completed run instead of launching a duplicate one; a plain task retry after a failure still creates a genuinely new run. Set the optional `idempotencyToken` property only if you need to key deduplication on something other than the task run itself — two executions sharing the same override value will cause the second one to adopt the first one's run. This does not dedup runs across separate Kestra executions or runs started outside Kestra.

`sql.Query` runs a SQL query against a Databricks SQL warehouse — set `host`, `httpPath`, `accessToken`, and `sql`. Optionally scope to a `catalog` and `schema`. Results are streamed to internal storage.

`dbfs.Upload` uploads a file from Kestra internal storage to DBFS — set `from` (a `kestra://` URI) and `to` (the DBFS destination path). `dbfs.Download` retrieves a file from DBFS by `from` path. Note: Databricks considers DBFS legacy per [official guidance](https://docs.databricks.com/aws/en/dbfs/unity-catalog); for new flows, use Unity Catalog Volumes tasks (`unitycatalog.volume.Upload` and `unitycatalog.volume.Download`) instead.

### DBFS trigger

Note: Databricks considers DBFS legacy per [official guidance](https://docs.databricks.com/aws/en/dbfs/unity-catalog); for new flows, store files in Unity Catalog Volumes instead (there is no file trigger for Volumes yet).

`dbfs.Trigger` polls an absolute DBFS directory at a fixed `interval` (default `PT1M`) and starts an execution when files are detected according to `on`, which defaults to `CREATE_OR_UPDATE`. Set `recursive: true` to watch nested partition directories. Because recursive listings are materialized on each poll, keep watched trees to a few thousand files.

The trigger persists file state in the namespace KV Store using `stateKey` (defaulting to a stable per-trigger key), with optional `stateTtl`. On the first poll, existing matching files are reported as `CREATE` events.

Use `regExp` to filter matching DBFS paths. `maxFiles` limits each execution to 1–1000 detected files (default `25`); remaining files stay eligible for later polls.

The trigger output exposes `trigger.files` and `trigger.size`. Each entry in `trigger.files` has exactly these keys: `path`, `fileSize`, `modificationTime`, `isDir` and `changeType` (`CREATE` or `UPDATE`).

The optional `action` runs after the trigger state is persisted:
- `NONE` leaves detected files in place.
- `MOVE` moves each detected file under `moveDirectory`, preserving its path relative to `from`.
- `DELETE` removes each detected file from DBFS.

`MOVE` requires an absolute `moveDirectory`. When `recursive: true`, the destination must be outside the watched `from` path to avoid detecting moved files again. Failed MOVE or DELETE operations are logged per file; the trigger still emits the detected batch, and the failed file remains in the source until it changes.


`cli.DatabricksCLI` runs Databricks CLI commands in a container — set `commands` (the `host` and authentication are passed to the CLI via environment variables). `cli.DatabricksSQLCLI` runs SQL statements through the Databricks SQL CLI — set `commands` along with the connection properties, and use `outputFiles` to persist the CLI output. Both run `beforeCommands` before the CLI, and on Kestra 2.1+ `durable: true` lets `beforeCommands` save and read checkpoints. On `cli.DatabricksSQLCLI`, if `env` also sets `DATABRICKS_TOKEN`, that value is used instead of `token`.

`genie.AskQuestion` asks a question of an existing Genie space — set `spaceId` and `question`. It blocks until Genie answers; `timeout` is an ISO-8601 duration (default 20 minutes) and must be greater than zero. `genie.Continue` sends a follow-up — set `conversationId` from the previous task. The space has to exist first. A text answer is returned on `text`. Generated SQL is returned on `query` with rows on `result`; a text-only answer leaves those unset. At most `maxRows` rows are returned (default 1000); a larger result fails and names `maxRows` and the row count.

## Unity Catalog

The `unitycatalog` tasks manage the Unity Catalog governance layer with the same `host` and `authentication` properties as every other task. Objects follow the three-level namespace `catalog.schema.table|volume`: creation and listing tasks take the parent parts (`catalogName`, `schemaName`) and a `name`, while `Get`, `Update` and `Delete` address a single object by `fullName` (`catalog.schema`, `catalog.schema.volume`, ...). Catalogs are addressed by `name`.

`unitycatalog.catalog` and `unitycatalog.schema` provide `Create`, `List`, `Get`, `Update` and `Delete`; set `force` on `Delete` to remove a non-empty object. `unitycatalog.table` provides `List`, `Get` and `Delete` only — tables are created with SQL, for example through `sql.Query`. `unitycatalog.table.Trigger` polls a schema every `interval` (default `PT5M`) and starts one execution for the tables discovered since the previous poll, exposed as `trigger.tables`, `trigger.fullNames` and `trigger.size`; known tables are persisted in the namespace KV Store, so with the default `on: CREATE` the first poll reports every existing table.

`unitycatalog.volume` provides `Create` (`MANAGED` by default; `EXTERNAL` requires `storageLocation`), `List`, `Get`, `Update` and `Delete` for volume metadata, plus `Upload` and `Download` for file content through the Databricks Files API, the replacement for the legacy DBFS tasks. Both take a `volumePath` in the form `/Volumes/<catalog>/<schema>/<volume>/<path>` and the volume must already exist; `Upload` reads `from` (a `kestra://` URI) and fails on an existing file unless `overwrite` is `true`, `Download` returns a storage `uri`.

`unitycatalog.grant.Get` returns the privileges granted directly on an object, set `securableType` (for example `SCHEMA`) and `fullName`, and optionally `principal`. `unitycatalog.grant.Update` applies a list of `changes`, each with a `principal` and the privileges to `add` or `remove`.

## Lakebase

Lakebase is Databricks' managed Postgres (OLTP). It speaks the standard Postgres wire protocol, but it does not use the `host` + `authentication` block shared by the other tasks in this plugin. `lakebase.Query`, `lakebase.Batch`, and `lakebase.Trigger` authenticate with flat OAuth M2M properties: `workspaceHost`, `clientId`, `clientSecret`, and `endpoint` (`projects/<project-id>/branches/<branch-id>/endpoints/<endpoint-id>`).

Each run calls `WorkspaceClient.postgres().generateDatabaseCredential` and opens its own JDBC connection. The service principal client ID is the Postgres username, and the minted token is the password. Tokens expire after about 60 minutes, so they are not pooled and must not be pasted into `plugin-jdbc-postgres` as a static password. SSL is on by default (`sslMode: REQUIRE`).

Set `database` to the Postgres database name. `host` is optional: when it is omitted, the Postgres hostname is resolved from the endpoint (`status.hosts.host`). `port` defaults to `5432`. The service principal needs Workspace access and a matching Postgres OAuth role.

`lakebase.Query` runs one statement. `fetchType` is `FETCH` (default), `FETCH_ONE`, `STORE`, or `NONE`. `lakebase.Batch` runs a prepared statement once per row from `parameterGroups` or from an Ion file (`from`). `lakebase.Trigger` polls on `interval` (default `PT1M`) and fires when the query returns at least one row.

## Zerobus Ingest

`zerobus.WriteRecords` pushes records into a Unity Catalog Delta table through the [Zerobus Ingest REST API](https://docs.databricks.com/aws/en/ingestion/zerobus-ingest).

Authenticate with OAuth client credentials: set `host`, `authentication.clientId` and `authentication.clientSecret`, plus `workspaceId` and either `region` or `endpoint`. The default endpoint domain follows `host`: `cloud.databricks.com` for AWS (for example `us-west-2`), `azuredatabricks.net` for Azure (for example `eastus`), and `gcp.databricks.com` for GCP (for example `us-east1`). Databricks documents short-lived OAuth tokens from a service principal as the only authentication for Zerobus Ingest. A PAT (`authentication.token`) is sent as a Bearer token but is unverified; prefer OAuth client credentials.

Provide the data with `records` (an inline list of objects) or `from` (a file in internal storage, Ion or JSON lines, one record per line; a single JSON array is not supported).

Records are sent in chunks of up to 500 records or 4 MB. Delivery is at-least-once, so a retried task can write records twice.

