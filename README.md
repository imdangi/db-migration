# DB Migration Service
### Spring Boot 3.4 · Spring Batch 5 · Java 21 · MS SQL Server

A **production-grade, fault-tolerant Export/Import utility** that moves millions of records from a source MS SQL Server database to CSV files (export) and from CSV files to a target MS SQL Server database (import).

---

## Architecture Overview

```
REST API (MigrationController)
    │
    ├─► exportJob  (Spring Batch)
    │     └─ for each table → partitioned master step
    │           ├─ partition_1 → JdbcPagingItemReader → RolloverFlatFileItemWriter
    │           ├─ partition_2 → JdbcPagingItemReader → RolloverFlatFileItemWriter
    │           └─ ... (N partitions × M threads)
    │
    └─► importJob  (Spring Batch)
          └─ importMasterStep (partitioned by CSV file)
                ├─ partition_1 → CsvMapItemReader → DynamicJdbcBatchItemWriter
                ├─ partition_2 → CsvMapItemReader → DynamicJdbcBatchItemWriter
                └─ ...
```

---

## Key Features

| Feature | Implementation |
|---|---|
| **Multi-threaded export** | `TaskExecutorPartitionHandler` with configurable thread pool |
| **Range-based partitioning** | PK range split for tables with numeric PKs; OFFSET/FETCH fallback |
| **CSV rollover** | `RolloverFlatFileItemWriter` – splits at configurable MB threshold |
| **Fault tolerance** | Retry (configurable attempts + backoff) + skip (configurable limit) |
| **Restartability** | Spring Batch `JobRepository` checkpoints; `resume=true` API flag |
| **Fast JDBC reads** | `JdbcPagingItemReader` + `WITH (NOLOCK)` + server-side cursor (`fetchSize`) |
| **Fast JDBC writes** | `PreparedStatement.addBatch()` bulk inserts |
| **Java 8+ streams** | Functional style throughout (streams, optionals, method references) |
| **Observability** | Actuator endpoints + Prometheus metrics + structured logging with MDC |
| **Swagger UI** | SpringDoc OpenAPI at `/migration/swagger-ui.html` |

---

## Tech Stack

| Library | Purpose |
|---|---|
| Spring Boot 3.4.2 | Core framework |
| Spring Batch 5 | Job orchestration, partitioning, checkpointing |
| Spring JDBC | Source reads, target writes |
| HikariCP | Connection pooling (source + target + batch-meta) |
| Apache Commons CSV 1.12 | CSV formatting and parsing |
| OpenCSV 5.9 | Alternative CSV utility |
| MS SQL Server JDBC 12.8 | Database driver |
| H2 | Spring Batch job-repository metadata |
| Lombok | Boilerplate reduction |
| Micrometer + Prometheus | Metrics |
| SpringDoc OpenAPI 2.7 | Swagger UI |

---

## Configuration

All settings live in `src/main/resources/application.yml`.

### Source / Target DataSources

```yaml
source:
  datasource:
    url: jdbc:sqlserver://HOST:1433;databaseName=SourceDB
    username: user
    password: pass

target:
  datasource:
    url: jdbc:sqlserver://HOST:1433;databaseName=TargetDB
    username: user
    password: pass
```

### Migration Settings

```yaml
migration:
  export:
    output-dir: ./export-output       # Output directory
    chunk-size: 5000                  # Rows per Spring Batch chunk
    fetch-size: 10000                 # JDBC streaming fetch size
    thread-pool-size: 8               # Parallel export threads
    max-retry: 3                      # Retry attempts per chunk
    retry-backoff-ms: 2000            # Wait between retries
    skip-limit: 100                   # Max skippable errors per step
    schemas:                          # Filter schemas (empty = default schema)
      - dbo
    exclude-tables:                   # Tables to skip
      - sysdiagrams
    csv:
      rollover-size-mb: 100           # Max CSV file size before rollover
      delimiter: ","
      null-value: "NULL"

  import:
    input-dir: ./export-output
    chunk-size: 5000
    thread-pool-size: 8
    batch-insert-size: 1000           # PreparedStatement batch insert size
    truncate-before-import: false
```

---

## REST API Reference

Base URL: `http://localhost:8080/migration/api/v1`

### Export

```http
POST /jobs/export
Content-Type: application/json

{
  "tables": ["Orders", "Customers"],   # Optional – omit for ALL tables
  "outputDir": "./my-export",          # Optional override
  "chunkSize": 10000,                  # Optional override
  "resume": false
}
```

### Import

```http
POST /jobs/import
Content-Type: application/json

{
  "tables": ["Orders"],                # Optional – omit for ALL CSV files
  "truncateBeforeImport": false,
  "resume": false
}
```

### Status & Control

```http
GET  /jobs/status/{executionId}        # Job execution status + step details
GET  /jobs/history/{jobName}?limit=10  # Recent executions
GET  /jobs/running/{jobName}           # Running executions
POST /jobs/stop/{executionId}          # Graceful stop

GET  /discovery/tables                 # List discoverable source tables
GET  /discovery/csv-files              # List CSV files in output directory
```

---

## CSV Rollover Naming Convention

```
export-output/
├── Orders.csv              ← first file (≤ rollover-size-mb)
├── Orders_part_002.csv     ← rollover file 2
├── Orders_part_003.csv     ← rollover file 3
├── Customers.csv
└── Products.csv
```

---

## Partitioning Strategy

| Condition | Strategy |
|---|---|
| Table has single numeric PK | **PK Range** – `WHERE pk BETWEEN :min AND :max` (no full-scan) |
| No numeric PK | **OFFSET/FETCH** – stateless paging (SQL Server native) |
| 0 rows | Single empty partition (writes header-only CSV) |

---

## Fault Tolerance

```
Chunk fails
    │
    ├─ Retry? (max-retry times with backoff)
    │     └─ Success → continue
    │
    └─ Still fails?
          ├─ Skip (if within skip-limit) → log + continue next chunk
          └─ Exceed skip-limit → FAIL step → job FAILED
                                        │
                                        └─ POST /jobs/export {"resume":true}
                                               → finds FAILED execution
                                               → restarts from last checkpoint
```

---

## Building & Running

```bash
# Build
mvn clean package -DskipTests

# Run
java -jar target/db-migration-service-1.0.0.jar

# With external config override
java -jar target/db-migration-service-1.0.0.jar \
  --source.datasource.url=jdbc:sqlserver://prod:1433;databaseName=ProdDB \
  --source.datasource.username=reader \
  --source.datasource.password=secret

# Tests
mvn test
```

---

## Swagger UI

`http://localhost:8080/migration/swagger-ui.html`

## H2 Console (Batch Metadata)

`http://localhost:8080/migration/h2-console`
- JDBC URL: `jdbc:h2:mem:batchdb`
- User: `sa` / no password

## Actuator

```
http://localhost:8080/migration/actuator/health
http://localhost:8080/migration/actuator/metrics
http://localhost:8080/migration/actuator/prometheus
```
