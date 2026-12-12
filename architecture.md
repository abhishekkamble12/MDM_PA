# N6 Bike Sharing Demand Analysis — Detailed System Architecture

> **Document role:** This file is the implementation-level architecture specification for the N6 Bike Sharing Demand project. It complements `project.md`: `project.md` defines the project context, requirements, constraints, and agent working rules; this file explains how the system is divided, how data moves through it, what each component owns, and how components must integrate.
>
> **Instruction to AI coding agents:** Read `project.md` first, then this file. Treat both as binding project context. When the repository differs from an example path here, inspect the repository and reconcile the difference explicitly. Do not create duplicate pipelines or competing schemas. Record any architectural change in both documents.

**Project:** N6 — Bike Sharing Demand Analysis  
**Architecture style:** Batch data engineering pipeline / single-node pseudo-distributed Hadoop  
**Host environment:** Windows + WSL2 Ubuntu 22.04 LTS  
**Target stack:** OpenJDK 17, Hadoop 3.4.2, Pig 0.18.0, Hive 4.1.0, Python 3  
**Selected source period:** January, February, and March 2024 Citi Bike trip data  
**Primary business timezone:** `America/New_York`  
**Primary data grain:** one row per trip  
**Status:** Architecture specification; not evidence that installation, ingestion, or jobs have completed.

---

## 1. Architecture goals and design principles

### 1.1 Goals

The system must:

1. Ingest three monthly Citi Bike trip archives from the official public data source.
2. Preserve original archives and extracted source CSVs for auditability.
3. Standardize, validate, and normalize trip records into one canonical interchange schema.
4. Produce a deterministic sample for fast correctness and smoke tests.
5. Store normalized inputs and outputs in HDFS and demonstrate HDFS directory, block-size, replication, and `fsck` requirements.
6. Execute two distinct Hadoop MapReduce analyses.
7. Execute a Pig Latin pipeline that derives ride duration and ranks station-pair routes.
8. Execute Hive SQL using external, managed, partitioned, Parquet, and ORC tables, joins, aggregations, and window ranking.
9. Export report-ready analytical results and create at least three charts from actual output files.
10. Generate an evidence-backed PDF report, with execution timings and screenshots.
11. Be reproducible on a resource-constrained, single-node WSL2 environment.

### 1.2 Design principles

- **One canonical trip contract:** every downstream engine reads the same normalized field order, null convention, time semantics, and units.
- **Raw data is immutable:** corrections and transformations happen in derived layers.
- **Batch-first:** this project is a repeatable batch pipeline, not a real-time system.
- **Engine responsibilities are distinct:** Python prepares and validates; HDFS stores; MapReduce demonstrates lower-level distributed aggregation; Pig expresses a dataflow; Hive provides SQL analytics; Python charts and reports results.
- **Outputs are data products:** every required query writes a durable machine-readable result, not only terminal output.
- **Evidence over assertions:** a feature is complete only when its output/log/evidence has been inspected and retained.
- **Laptop-safe execution:** run sequentially, test with sample data first, and avoid excessive container memory or duplicate copies.
- **No fabricated analysis:** synthetic fixtures can test code but cannot be used for final findings or presented as Citi Bike outcomes.

### 1.3 Non-goals

This architecture does not provide a production multi-node cluster, real-time ingestion, live station inventory, a user-facing web dashboard, or a predictive machine-learning model. Trip records allow inference of station trip flows; they do not prove how many bikes or docks were physically present at a station at a particular moment.

---

## 2. System context and component boundaries

### 2.1 Context diagram

```mermaid
flowchart LR
    SRC[Official Citi Bike System Data] --> ING[Download and archive]
    ING --> RAW[Local immutable raw layer]
    RAW --> PRE[Python preprocessing and quality checks]
    PRE --> CAN[Canonical trip files and manifest]
    CAN --> HDFS[HDFS data lake]
    HDFS --> MR[Hadoop Streaming MapReduce]
    HDFS --> PIG[Apache Pig]
    HDFS --> HIVE[Apache Hive]
    MR --> OUT[Local results and logs]
    PIG --> OUT
    HIVE --> OUT
    OUT --> CHART[Python charts]
    OUT --> REPORT[PDF report builder]
    CHART --> REPORT
    EVID[Execution evidence and screenshots] --> REPORT
    REPORT --> SUB[Submission package]
```

### 2.2 Logical layers

| Layer | Main components | Responsibility | Durable artifacts |
|---|---|---|---|
| Source | Citi Bike archive URLs | Supply source trip records | Source URL manifest |
| Landing | `download.sh`, ZIP/CSV storage | Retrieve without mutating source | ZIPs, extracted CSVs, SHA-256 manifest |
| Preparation | `preprocess.py`, validation tests | Normalize, type, quality-check, sample | Canonical TSV, sample TSV, quality summary |
| Storage | HDFS NameNode/DataNode | Store input, staging, table data, outputs | HDFS directory tree and block metadata |
| Batch compute | Hadoop Streaming | Station counts and hourly duration averages | MapReduce output directories and timing logs |
| Dataflow | Apache Pig | Duration quality and top station-pair routes | Pig output directory and script log |
| SQL analytics | Hive Metastore + Hive execution engine | Tables, partitions, SQL aggregates, joins, ranks | Managed tables and query output files |
| Presentation | Python/Matplotlib | Charts from exported result files | PNG charts |
| Reporting | ReportLab or equivalent | Assemble evidence and interpretation | PDF report |
| Evidence | Bash logs, screenshots, manifests | Prove reproducibility and completion | Logs, screenshots, timing tables, versions |

### 2.3 Component ownership and boundaries

**Download layer** owns retrieval, source URL tracking, checksums, and archive integrity. It must not clean or transform data.

**Preprocessing layer** owns source schema discovery, canonical field mapping, timestamp normalization, quality classification, duplicate detection, and deterministic sampling. It must not calculate final business conclusions.

**HDFS layer** owns distributed storage paths and their storage characteristics. It does not own business rules.

**MapReduce layer** owns the two required low-level aggregation examples. It should stay intentionally focused and independently testable.

**Pig layer** owns the station-pair route pipeline and required Pig operator demonstration.

**Hive layer** owns relational table definitions and the main report-grade analytical queries. It is the primary source for most final charts.

**Presentation layer** reads exported TSV/CSV result files only. It must not silently recompute analytical logic that belongs in Hive or Pig.

**Report layer** assembles measured results, tables, charts, methodology, interpretations, limitations, and evidence. It must not invent missing values.

---

## 3. Physical deployment architecture

### 3.1 Single-node WSL2 topology

The project runs on one Windows laptop. WSL2 hosts Ubuntu, and Hadoop daemons run as separate local processes inside Ubuntu.

```mermaid
flowchart TB
    WIN[Windows host] --> WSL[WSL2 virtualized Linux environment]
    WSL --> UB[Ubuntu 22.04]
    UB --> JVM[OpenJDK 17]
    UB --> HADOOP[Hadoop 3.4.2]
    HADOOP --> NN[NameNode]
    HADOOP --> DN[DataNode]
    HADOOP --> RM[ResourceManager]
    HADOOP --> NM[NodeManager]
    UB --> PIG[Pig 0.18.0]
    UB --> HIVE[Hive 4.1.0]
    UB --> PY[Python preprocessing / charts / report]
    HIVE --> META[Embedded Derby metastore for single-user coursework]
    NN --> DN
    RM --> NM
```

### 3.2 Deployment characteristics

- The cluster is **pseudo-distributed**, not physically distributed. Services are separate processes but share one machine and one failure domain.
- HDFS replication baseline is `1`, because there is only one DataNode.
- A requested replication value of `2` can demonstrate the replication configuration command, but one DataNode cannot create two independent physical replicas. Evidence must state this limitation.
- NameNode metadata and DataNode blocks should live under the Ubuntu Linux filesystem, normally `/home/<linux-user>/...`, not under `/mnt/c`.
- The WSL2 memory cap and YARN limits must be configured conservatively. The recommended initial resource envelope is roughly 8 GB WSL memory on a 16 GB laptop, subject to the actual machine configuration.
- Start HDFS and YARN before submitting jobs. Stop daemons after the session to release resources.

### 3.3 Version and runtime validation

The version values above are the project's target baseline from `project.md`; they are not a substitute for validation.

1. Record actual `java -version`, `hadoop version`, `pig -version`, and `hive --version` output.
2. Run Hadoop's built-in WordCount example.
3. Run a small Pig local-mode script, then a Pig Hadoop execution test.
4. Create and query a Hive managed table, then test Parquet and ORC writes.
5. Inspect Hive's actual execution engine and available dependencies. Hive 4.1.0's default engine behavior may involve Tez; do not assume Tez is installed just because Hive starts. If the project intentionally selects MapReduce mode, verify that the installed Hive distribution can execute the test query with that mode. If it cannot, configure the supported engine and its dependencies or revise the version baseline deliberately.
6. Record any compatibility workaround in `project.md`, `README.md`, and `evidence/environment/`.

Do not randomly copy JARs between installations to resolve dependency issues. Preserve the full stack trace, Java version, classpath, Hive configuration, and execution-engine setting before changing anything.

---

## 4. Repository and filesystem architecture

### 4.1 Suggested repository structure

The AI agent must inspect the current repository before creating directories. The following is the target logical structure; adapt to existing filenames rather than making parallel copies.

```text
N6_Bike_Sharing/
├── project.md
├── architecture.md
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   ├── project.env.example
│   └── versions.txt
├── data/
│   ├── raw/
│   │   ├── zips/
│   │   └── extracted/
│   ├── normalized/
│   │   ├── trips.tsv
│   │   ├── stations.tsv
│   │   └── quality_summary.tsv
│   ├── sample/
│   │   └── trips_sample.tsv
│   └── manifests/
│       └── source_manifest.json
├── scripts/
│   ├── download.sh
│   ├── preprocess.py
│   ├── validate_data.py
│   ├── hdfs_setup.sh
│   ├── run_mapreduce.sh
│   ├── run_pig.sh
│   ├── run_hive.sh
│   ├── build_charts.py
│   └── build_report.py
├── mapreduce/
│   ├── mapper.py
│   └── reducer.py
├── pig/
│   └── routes.pig
├── hive/
│   ├── 01_tables.sql
│   ├── 02_load.sql
│   └── 03_analysis.sql
├── tests/
│   ├── fixtures/
│   ├── test_preprocess.py
│   ├── test_mapreduce.py
│   └── test_outputs.py
├── results/
│   ├── mapreduce/
│   ├── pig/
│   └── hive/
├── charts/
├── logs/
│   ├── setup/
│   ├── mapreduce/
│   ├── pig/
│   └── hive/
├── evidence/
│   ├── environment/
│   ├── hdfs/
│   ├── timings/
│   └── screenshots/
└── dist/
```

### 4.2 Local path configuration

All scripts should read shared path settings from one configuration file or a common shell/Python config module. Avoid repeating user-specific home paths throughout scripts.

Recommended values:

```bash
PROJECT_ROOT="$HOME/N6_Bike_Sharing"
DATA_RAW="$PROJECT_ROOT/data/raw"
DATA_NORMALIZED="$PROJECT_ROOT/data/normalized"
DATA_SAMPLE="$PROJECT_ROOT/data/sample"
RESULTS_DIR="$PROJECT_ROOT/results"
LOGS_DIR="$PROJECT_ROOT/logs"
EVIDENCE_DIR="$PROJECT_ROOT/evidence"
HDFS_BASE="/user/${USER}/n6_bike"
```

Configuration should be overrideable using environment variables or CLI arguments. Do not commit personal absolute paths, credentials, or secrets.

### 4.3 HDFS directory architecture

Create at least three HDFS directories. The preferred project tree is:

```text
/user/<linux-user>/n6_bike/
├── raw/             # Canonical normalized TSV input staged for engines
├── sample/          # Deterministic sample TSV for smoke tests and sample timings
├── clean/           # Optional validated/filtered analytical input if materialized
├── reference/       # Station reference data, if staged separately
├── output/
│   ├── mapreduce/
│   │   ├── sample_station_counts/
│   │   ├── full_station_counts/
│   │   ├── sample_avg_duration/
│   │   └── full_avg_duration/
│   ├── pig/
│   │   ├── sample_top_routes/
│   │   └── full_top_routes/
│   └── hive_exports/
└── warehouse/       # Optional project-managed location; Hive table locations remain explicit
```

**Naming rule:** `raw/` on HDFS means the canonical interchange records before analytical filtering; it does not mean the original ZIP archive. The source archives remain in local `data/raw/zips/` and extracted source CSVs in local `data/raw/extracted/`. This distinction must appear in README documentation.

Use unique output paths for every run mode. Hadoop/Pig jobs generally refuse to write to an existing output directory. Remove only the specific prior output path after confirming that it is a generated result and preserving its logs/evidence.

---

## 5. Data architecture and canonical contract

### 5.1 Source data

Official dataset discovery page:

- https://citibikenyc.com/system-data

Selected month archives:

```text
https://s3.amazonaws.com/tripdata/202401-citibike-tripdata.csv.zip
https://s3.amazonaws.com/tripdata/202402-citibike-tripdata.csv.zip
https://s3.amazonaws.com/tripdata/202403-citibike-tripdata.csv.zip
```

Archive names, URLs, retrieval time, file sizes, SHA-256 hashes, extracted file paths, and row counts must be recorded in a manifest. The source page is authoritative if archive naming or availability changes.

### 5.2 Canonical logical schema

One logical record represents one Citi Bike trip.

| # | Field | Logical type | Required? | Description |
|---:|---|---|---|---|
| 1 | `ride_id` | STRING | Yes | Trip identifier |
| 2 | `started_at` | STRING / timestamp | Yes | Source trip start timestamp, interpreted in New York local time |
| 3 | `ended_at` | STRING / timestamp | Yes | Source trip end timestamp, interpreted in New York local time |
| 4 | `start_station_id` | STRING | Preferred | Start station identifier; preserve as string |
| 5 | `start_station_name` | STRING | No | Start station display name |
| 6 | `end_station_id` | STRING | Preferred | End station identifier; preserve as string |
| 7 | `end_station_name` | STRING | No | End station display name |
| 8 | `member_casual` | STRING | Yes | Normalized rider class: `member` or `casual` |
| 9 | `start_ms` | BIGINT | Yes | Start instant as epoch milliseconds |
| 10 | `end_ms` | BIGINT | Yes | End instant as epoch milliseconds |
| 11 | `month` | STRING | Yes | Partition key `YYYY-MM`, derived from local `started_at` |

### 5.3 Physical interchange format

- Format: UTF-8, tab-separated values (TSV).
- Field order: exactly the 11 fields above.
- Header: no header row in the engine input files, unless every loader is explicitly configured to skip it. Prefer headerless files for predictable Pig and Hive loading.
- Null token: use the single documented token `\\N` for missing values. Every consumer must interpret it consistently. Do not mix empty string and `\\N` without a documented conversion.
- Escape/clean: tabs, carriage returns, and newlines inside text values must be sanitized or escaped so one trip remains exactly one physical TSV record.
- Encoding: UTF-8.
- IDs: always strings; never parse station IDs as numeric values because identifiers can be alphanumeric or contain leading zeros.
- `start_ms` and `end_ms`: integer milliseconds, never seconds or microseconds.

The normalized TSV file can be one file or a controlled collection of monthly files. A manifest must tell each downstream process which files belong to a run. If a directory contains multiple files, loaders must exclude `_SUCCESS`, hidden files, and non-data files.

### 5.4 Timestamp semantics

- Parse Citi Bike timestamp strings as New York local timestamps using the IANA timezone `America/New_York`.
- Preserve the original timestamp text in `started_at` and `ended_at` for traceability.
- Compute epoch milliseconds only after resolving the local timezone. Do not treat a naive local timestamp as UTC.
- Explicitly detect daylight-saving ambiguous or nonexistent local times. Record how they are handled and count affected records.
- For hour, day-of-week, weekday/weekend, month, and week grouping, use local New York calendar semantics.
- Use `started_at` for demand time buckets, not `ended_at`.
- Use Monday as the start of the reporting week and document the exact SQL/date logic.

### 5.5 Validation and quality classifications

The preparation layer must report at least:

- raw row count by source file and month;
- valid row count;
- missing/blank `ride_id`;
- duplicate `ride_id`;
- missing/unparseable start or end timestamp;
- `end_ms <= start_ms`;
- missing start/end station IDs and names;
- invalid or unknown `member_casual` values;
- duration under 1 minute;
- duration over 24 hours;
- daylight-saving parsing anomalies;
- rows excluded from the clean-duration analysis.

Do not silently drop rows. Each exclusion category needs a count and a reason. Quality counts must reconcile: raw records = retained + excluded, after accounting for any duplicates or overlapping categories. Where quality categories overlap, document whether the summary uses primary reason or multi-label counts.

### 5.6 Duration rules

```text
duration_ms      = end_ms - start_ms
duration_minutes = duration_ms / 60000.0
```

For standard duration analysis, include records with duration from 1 minute through 1440 minutes inclusive. Exclude duration `< 1` or `> 1440` minutes. Also exclude non-positive duration and invalid timestamps. Use the same duration rule in Pig and the MapReduce duration job so the results are comparable.

Trip-demand analysis needs its own inclusion statement. Unless the assignment or code explicitly defines otherwise, station-demand counts should include records with valid `ride_id`, valid start timestamp, known rider type, and valid start station ID, while not requiring a plausible end timestamp if the business metric is simply a started trip. Prefer one common clean-record filter across engines and document exceptions.

### 5.7 Deterministic sample

Generate a reproducible sample by stable hashing `ride_id` (for example, retain IDs whose hash value falls below a fixed threshold corresponding to approximately 1%). Record algorithm, seed/threshold, and sample row count in the manifest. Never use a non-deterministic random sampling call for the project sample.

The sample exists for fast development and sample-vs-full timing comparisons. It is not the source for final headline findings unless the final report explicitly labels it as sample-only.

---

## 6. End-to-end processing sequence

### 6.1 Pipeline sequence diagram

```mermaid
sequenceDiagram
    autonumber
    participant S as Citi Bike Source
    participant D as Download Script
    participant P as Python Preprocessor
    participant L as Local Data/Manifest
    participant H as HDFS
    participant M as MapReduce
    participant G as Pig
    participant V as Hive
    participant C as Charts/Report

    S->>D: Monthly ZIP archives
    D->>L: Save ZIPs, extract CSVs, checksums
    L->>P: Source CSV paths + manifest
    P->>P: Schema mapping, timestamp parse, quality checks
    P->>L: Canonical full TSV + deterministic sample + quality summary
    L->>H: Upload canonical full and sample data
    H->>M: Full/sample trip records
    M->>H: Station counts and duration aggregates
    H->>G: Canonical TSV input
    G->>H: Top station-pair routes
    H->>V: External raw table input
    V->>V: Load managed month-partitioned Parquet + station ORC
    V->>H: Hive analytical exports
    H->>C: Retrieve report-ready TSVs
    C->>C: Validate output files, create charts, assemble PDF
```

### 6.2 Run phases

| Phase | Input | Processing | Output | Gate before next phase |
|---|---|---|---|---|
| 0. Environment | WSL2 Ubuntu | Check versions, memory, disk, services | Environment snapshot | Hadoop/Pig/Hive command availability captured |
| 1. Ingest | Official monthly URLs | Download, verify ZIP, extract, manifest | Raw ZIPs/CSVs | All three selected months present; checksum recorded |
| 2. Prepare | Extracted CSVs | Normalize, validate, timestamp conversion, sample | Full/sample TSV + quality summary | Schema, row count, quality reconciliation pass |
| 3. HDFS | Full/sample TSV | Create dirs, upload, inspect fsck/block/replication | HDFS input tree + evidence | HDFS read-back matches local counts/size expectations |
| 4. MapReduce sample | HDFS sample | Run two jobs | Sample outputs + timing | Local expected fixture and sample output checks pass |
| 5. Pig sample | HDFS sample | Duration, filters, group routes, top 20 | Sample routes + log | Route output schema and ordering pass |
| 6. Hive sample | HDFS sample | Tables, load, small SQL checks | Sample query outputs | Parquet/ORC/table/query smoke tests pass |
| 7. Full execution | HDFS full data | Run jobs sequentially | Full result outputs + timing | All expected outputs exist and are non-empty where expected |
| 8. Presentation | Exported results | Generate >=3 charts and tables | Charts | Chart data traces to actual result files |
| 9. Reporting | Results + evidence | Build and review report | PDF and submission files | PDF opens; citations and caveats present |

If a gate fails, stop at that phase, preserve the logs, fix the root cause, and rerun only the relevant stage.

---

## 7. HDFS storage and administration architecture

### 7.1 HDFS responsibility

HDFS stores canonical input, sample input, optional cleaned inputs, MapReduce/Pig outputs, and Hive warehouse data. Local disk remains responsible for original ZIP archives, source CSVs, configuration, code, logs, screenshots, charts, and final report.

### 7.2 Required HDFS demonstrations

1. Create at least three project directories. The target tree above contains five or more.
2. Capture recursive `hdfs dfs -ls` output.
3. Capture disk usage with `hdfs dfs -du -h`.
4. Run `hdfs fsck` with files, blocks, and locations and save the complete output.
5. Use a non-default block size on at least one upload (target: 32 MiB = 33,554,432 bytes) and verify the resulting block metadata.
6. Demonstrate a replication-factor change on a controlled test file; capture before/after state and restore the baseline.

### 7.3 Block-size configuration

The configured cluster default may be 64 MiB. The assignment demonstration should upload a selected test/input file with a one-off 32 MiB setting, then inspect HDFS metadata. Do not infer the block size from a command alone; verify it with `hdfs fsck` or NameNode metadata.

### 7.4 Replication semantics

With one DataNode, replication factor 1 is the physically satisfiable baseline. Setting replication to 2 is a configuration demonstration only and will leave a block under-replicated or otherwise unsatisfied until another DataNode exists. Report the observed result accurately. Never state that a second physical copy exists on the same DataNode.

### 7.5 HDFS permissions and ownership

Use the current Linux user for project directories. Only change permissions where Hive or YARN needs access. Do not broadly apply world-writable permissions to the whole HDFS tree. Hive's `/tmp` and warehouse access should be configured deliberately according to the local cluster setup.

---

## 8. Hadoop MapReduce architecture

MapReduce is implemented with Hadoop Streaming and Python so that the logic is inspectable and unit-testable. Each job must work on sample and full datasets.

### 8.1 Hadoop Streaming data contract

- Input: canonical headerless TSV, 11 fields per line.
- Mapper: Python 3 script invoked by Hadoop Streaming.
- Reducer: Python 3 script invoked by Hadoop Streaming.
- Key/value separation: Hadoop Streaming tab separator.
- Use `-files` or a stable job packaging method to ship mapper/reducer code.
- Send diagnostic output only to stderr; stdout must contain valid key/value records only.
- Every mapper must validate field count and required fields and send invalid-row counters to stderr using a format supported by Hadoop Streaming.
- Do not allow debugging `print()` output on stdout.

### 8.2 Job A — Trip count by start station

**Purpose:** identify high-demand station origins using MapReduce.

**Input:** full or sample canonical TSV.  
**Mapper input:** one trip row.  
**Mapper output:** `start_station_id<TAB>1`.  
**Reducer:** sum all values for a station key.  
**Output fields:** `start_station_id`, `trip_count`.

Algorithm:

```text
for each input trip:
    parse the 11 TSV fields
    if record passes the documented station-demand inclusion rule:
        emit(start_station_id, 1)

for each grouped start_station_id:
    emit(start_station_id, sum(counts))
```

Validation invariants:

- `trip_count` is a non-negative integer.
- One output row per start station ID.
- Sum of all output `trip_count` equals the number of accepted input trips with a start station ID.
- Sorting is performed when producing report-ready top-N results; reducer key order alone is not a global descending ranking.

### 8.3 Job B — Average duration by start hour and rider class

**Purpose:** compare ride duration patterns across local start hours and rider types.

**Key:** `hour|member_casual`, where hour is `00` through `23` based on New York local `started_at`.  
**Mapper value:** a duration sum component and count component, preferably duration milliseconds and `1`.  
**Reducer output:** `hour`, `member_casual`, `average_duration_minutes`, `trip_count`.

Algorithm:

```text
for each input trip:
    parse timestamps and rider class
    compute duration_ms = end_ms - start_ms
    validate duration and timestamp
    derive local hour from started_at
    emit(hour|rider_type, duration_ms, 1)

for each key:
    total_ms = sum(duration_ms)
    total_count = sum(count)
    average_minutes = total_ms / total_count / 60000.0
    emit(hour, rider_type, average_minutes, total_count)
```

A combiner is valid only if it carries a pair `(sum_duration_ms, count)`; do not average partial averages without weighting them by counts.

**Duration inclusion:** duration from 1 minute through 24 hours inclusive, subject to valid timestamp and allowed rider class. This matches the standard duration-analysis rule.

Validation invariants:

- Hour is in `[0, 23]`.
- Rider class is exactly `member` or `casual`.
- Average duration is positive and no more than 1440 minutes, subject to the inclusive boundary.
- `trip_count` is positive for every emitted group.
- Recompute one small fixture manually and compare exact counts and approximate averages.

### 8.4 Execution and timing

Run sample jobs first, then full jobs. Each run must capture:

- run ID and timestamp;
- job name and run mode (`sample`/`full`);
- input HDFS path and input record count;
- output HDFS path;
- elapsed wall-clock seconds;
- exit code;
- Hadoop job ID;
- map/reduce counters available from the job;
- Hadoop, Java, and Python versions;
- relevant memory/container settings.

Timing table contract:

```text
job_name,run_mode,input_rows,start_time,end_time,elapsed_seconds,
map_input_records,reduce_input_records,output_records,exit_code,job_id,notes
```

No sample/full speedup claim is valid without both row counts and machine configuration.

---

## 9. Apache Pig architecture

### 9.1 Responsibility

Pig demonstrates a high-level dataflow for duration derivation and origin-destination pair analysis. It complements rather than duplicates the Hive SQL analysis.

### 9.2 Input and output

**Input:** canonical TSV from HDFS `raw/` or `sample/`.  
**Output:** HDFS `output/pig/<run_mode>_top_routes/`, then copied to local `results/pig/`.

### 9.3 Logical Pig dataflow

```mermaid
flowchart TD
    A[LOAD canonical trips] --> B[FOREACH derive duration_minutes and select fields]
    B --> C[FILTER valid IDs, rider type, timestamps]
    C --> D[FILTER duration >= 1 and <= 1440]
    D --> E[DISTINCT or deduplicate route/station reference as appropriate]
    D --> F[GROUP by start_station_id and end_station_id]
    F --> G[FOREACH group: COUNT trips]
    G --> H[JOIN station lookup twice when names are available]
    H --> I[ORDER by trip_count descending]
    I --> J[LIMIT 20]
    J --> K[STORE route result]
```

The exact implementation may simplify this flow, but the script must visibly demonstrate at least six required Pig operators and at least one built-in function or UDF. Recommended visible operators: `LOAD`, `FOREACH`, `FILTER`, `DISTINCT`, `GROUP`, `JOIN`, `ORDER`, and `LIMIT`. Recommended built-ins include `COUNT`, `LOWER`, and `FLATTEN`, provided the installed Pig version supports their argument types.

### 9.4 Required semantics

- Compute duration in minutes from `end_ms - start_ms` divided by 60,000.
- Exclude trips shorter than one minute or longer than 24 hours for the clean-duration route analysis.
- Exclude missing start or end station IDs from pair counting.
- Normalize rider class consistently if used in the route grouping.
- Group by both start and end station identifiers; do not group by station names alone.
- Count trip records per directed pair. A→B and B→A are different routes.
- Sort descending by route count and limit to 20.
- Where possible, join station labels to create a readable route output. If station-name collisions or inconsistent names exist, resolve names using a documented deterministic station dimension rather than a non-deterministic aggregate.

### 9.5 Pig result contract

Recommended columns:

```text
start_station_id,start_station_name,end_station_id,end_station_name,trip_count
```

Required checks:

- At most 20 rows.
- `trip_count` is an integer greater than zero.
- Results are ordered non-increasing by count.
- No route has a null station ID.
- A small fixture confirms that directionality and grouping are correct.

The script must write output files and logs. A `DUMP` to terminal is useful for debugging but is not a deliverable by itself.

---

## 10. Apache Hive architecture

### 10.1 Hive subsystem responsibilities

Hive provides SQL table metadata and SQL analytics over the HDFS data. Its catalog/metastore stores database, table, partition, and storage metadata. Table data remains in HDFS.

For a one-user coursework environment, an embedded Derby metastore may be acceptable, but it allows only one user/process using that embedded database at a time. If HiveServer2/Beeline is used, start and validate the required services explicitly. Do not concurrently launch multiple Hive processes against one embedded Derby database.

### 10.2 Logical database and tables

Database:

```sql
CREATE DATABASE IF NOT EXISTS n6_bike;
```

Recommended table set:

| Table | Type | Storage | Partitioning | Purpose |
|---|---|---|---|---|
| `raw_trips_external` | External | Text/TSV | None | Read canonical interchange data without owning it |
| `trips` | Managed | Parquet | `month` | Main optimized trip fact table |
| `stations` | Managed | ORC | None | Deduplicated station reference dimension |
| Optional `station_weekly_demand` | Managed | ORC/Parquet | Optional week/month | Materialized weekly aggregate for repeatable reporting |

At minimum, assignment evidence must clearly show an external table, a managed table, a month-partitioned table, and Parquet or ORC storage. The preferred architecture demonstrates both Parquet and ORC.

### 10.3 External raw table

Logical columns should map to the 11 canonical fields. Declare:

- `ride_id STRING`
- `started_at STRING`
- `ended_at STRING`
- `start_station_id STRING`
- `start_station_name STRING`
- `end_station_id STRING`
- `end_station_name STRING`
- `member_casual STRING`
- `start_ms BIGINT`
- `end_ms BIGINT`
- `month STRING`

Define the TSV delimiter and null representation explicitly. The external table location should point to the HDFS path containing only canonical TSV data files (not ZIP files, source CSVs, logs, or query outputs).

### 10.4 Managed partitioned Parquet fact table

The managed table `trips` should contain the first ten business fields and use `month` as a partition column. Store it as Parquet. Insert data from the external table, with `month` as the final partition expression in the dynamic partition insert.

Partitioning rules:

- Partition key format is `YYYY-MM`.
- Enable dynamic partitioning explicitly when loading all three months.
- Verify partitions using `SHOW PARTITIONS n6_bike.trips`.
- Ensure a rerun does not append duplicate records. Prefer an idempotent overwrite/rebuild of the selected three-month target partitions or explicitly delete/recreate only those known project partitions before reloading.
- Verify each partition's row count against preprocessing manifest counts after the documented exclusions.

### 10.5 Station ORC dimension

Create a managed `stations` table stored as ORC with at least:

```text
station_id STRING
station_name STRING
```

Build station reference rows using both start- and end-station observations. Choose one name per station ID deterministically. A suitable policy is most frequently observed non-null name, with deterministic tie-breaking. Document cases where one ID maps to multiple names and where names exist without IDs. Do not assume station names are unique.

### 10.6 Query architecture and required analytical outputs

Every query should write to a stable HDFS directory using `INSERT OVERWRITE DIRECTORY` or an equivalent safe export pattern, then be copied locally to `results/hive/`. Output order, delimiter, field list, numeric precision, and null behavior must be fixed and documented.

#### Query A — Top 20 start stations

- Source: managed `trips`, joined with `stations` for station labels.
- Group by start station ID and station name.
- Count trips.
- Sort descending by count, with stable station-ID tie-break.
- Limit to 20.
- Output: `top_stations.tsv`.

#### Query B — Hourly member versus casual demand

- Derive start hour from New York local `started_at`.
- Use conditional aggregation with `CASE WHEN member_casual='member' THEN ...` and the analogous `casual` expression.
- Return both counts and, if useful, percentage shares.
- Group and order by hour 0–23.
- Output: `hourly_rider_mix.tsv`.

#### Query C — Weekday demand by hour

- Derive local weekday and hour from `started_at`.
- Exclude weekends for weekday commute analysis; optionally retain a separate weekend comparison.
- Group by weekday and hour.
- Output: `weekday_hourly_demand.tsv`.

#### Query D — Ride-duration distribution

- Use the documented valid-duration population (1–1440 minutes inclusive).
- Create stable buckets such as `[1,5)`, `[5,10)`, `[10,20)`, `[20,30)`, `[30,60)`, and `[60,1440]` minutes. Use labels that sort chronologically or an explicit numeric sort key.
- Include bucket order, label, and count.
- Output: `duration_distribution.tsv`.

#### Query E — Station starts/ends and inferred net flow

- Aggregate starts and ends by station ID, preferably using a union-all of start and end events followed by conditional aggregation or separate aggregates joined by station ID.
- Define `net_loss = starts - ends` consistently.
- Positive `net_loss`: more recorded trips originate than terminate at this station for the selected period; this suggests net departure pressure.
- Negative `net_loss`: more recorded trips terminate than originate; this suggests net arrival pressure.
- Use station labels by joining `stations`.
- Output: `station_flows.tsv`.

This is an inferred flow indicator from trip starts/ends, not a count of bikes physically available and not a direct inventory measurement.

#### Query F — Weekly station demand ranking

- Use Monday-based week start derived from local trip start date.
- Count station starts per station/week.
- Apply a window function such as `RANK()` or `DENSE_RANK()` partitioned by week, ordered by trip count descending.
- Include week, station ID, station name, trip count, and rank.
- Output: `weekly_station_rank.tsv`.

#### Query G — Data quality summary

- Aggregate by source month.
- Compare raw rows, valid rows, and available quality categories.
- If a category is calculated in Python preprocessing, load its summary as a separate table or include it in the report. Do not imply Hive independently derived a number it merely received.
- Output: `quality_summary.tsv`.

### 10.7 Hive engine and service validation

Do not treat `hive --version` as proof that Hive query execution is integrated with Hadoop. Record:

- Hive execution engine value;
- availability of required runtime (for example Tez when configured);
- metastore initialization result;
- whether Hive executes a simple `SELECT` and a table write;
- whether Parquet and ORC inserts and reads succeed;
- query execution IDs/logs and exit codes.

For this single-user setup, avoid parallel Hive invocations against the same embedded Derby metastore. Use Beeline/HiveServer2 if the setup is configured for it, otherwise document the chosen CLI path and its limitations.

---

## 11. Analytical result contracts and lineage

### 11.1 Canonical local result files

These filenames should be treated as the report/presentation interface. If existing scripts use shorter aliases (for example `durations.tsv`), either rename them or map them explicitly; do not let charts or report scripts guess which filename exists.

| File | Producer | Minimum columns | Main use |
|---|---|---|---|
| `mapreduce_station_counts.tsv` | MapReduce Job A | `station_id,trip_count` | MR validation and counts |
| `mapreduce_avg_duration.tsv` | MapReduce Job B | `hour,member_casual,avg_duration_minutes,trip_count` | Hour/rider duration comparison |
| `top_routes.tsv` | Pig | `start_station_id,start_station_name,end_station_id,end_station_name,trip_count` | Top station pairs |
| `top_stations.tsv` | Hive | `station_id,station_name,trip_count` | Top station demand |
| `hourly_rider_mix.tsv` | Hive | `hour,member_trips,casual_trips` plus optional shares | Rider segment comparison |
| `weekday_hourly_demand.tsv` | Hive | `weekday,hour,trip_count` | Commute peak analysis |
| `duration_distribution.tsv` | Hive | `bucket_order,bucket_label,trip_count` | Duration distribution |
| `station_flows.tsv` | Hive | `station_id,station_name,starts,ends,net_loss` | Inferred rebalancing pressure |
| `weekly_station_rank.tsv` | Hive | `week_start,station_id,station_name,trip_count,rank` | Weekly rank changes |
| `quality_summary.tsv` | Python and/or Hive | `month,raw_rows,valid_rows,...` | Data-quality reporting |

Every output should have an associated metadata sidecar or manifest that identifies producer script/query version, run mode, input snapshot/manifest, generation time, row count, schema, and output path.

### 11.2 Data lineage matrix

| Analytical output | Source layer | Processing owner | Downstream use |
|---|---|---|---|
| Station counts | Canonical trips in HDFS | MapReduce Job A | Cross-check demand totals; technical evidence |
| Average duration by hour/rider | Canonical trips in HDFS | MapReduce Job B | Cross-check temporal duration behaviour |
| Top route pairs | Canonical trips in HDFS | Pig | Route-pair chart/table |
| Top 20 stations | Managed Hive `trips` + `stations` | Hive | Primary station demand chart |
| Rider mix by hour | Managed Hive `trips` | Hive | Member/casual chart |
| Weekday hourly demand | Managed Hive `trips` | Hive | Commute heatmap/line chart |
| Duration buckets | Managed Hive `trips` | Hive | Ride duration distribution chart |
| Station flows | Managed Hive `trips` + `stations` | Hive | Rebalancing flow chart/recommendations |
| Weekly station rank | Managed Hive `trips` + `stations` | Hive | Station growth/decline interpretation |
| Quality summary | Preprocessing manifest and optional Hive aggregation | Python/Hive | Methodology/limitations in report |

### 11.3 Cross-engine reconciliation

The agent must implement reconciliation checks wherever the query definitions overlap:

- Compare total included station starts in MapReduce against the total included station-start count in Hive, after matching inclusion filters.
- Compare one or more hour/rider aggregates from MapReduce with a Hive aggregate for the same duration-valid population. Use numeric tolerance for floating-point averages.
- Compare Pig route-pair counts against a Hive route-pair query for a small validation sample or a selected subset if that query is added.
- Check that sum of hourly rider counts equals the selected total trip population for the same filters.
- Check that station starts and ends are consistent with their respective filtered populations; do not assume starts equal ends when missing stations or differing inclusion filters exist.

Any mismatch must be explained by a specific filter, null rule, duplicate rule, timestamp rule, or bug. Never resolve mismatches by silently altering output values.

---

## 12. Charting and presentation architecture

### 12.1 Chart inputs

Charts must be generated from exported Hive/Pig TSV result files. The charting program may format and aggregate only what is necessary for visualization; it should not independently redefine trip eligibility, duration validity, week semantics, or station-flow sign.

### 12.2 Minimum and preferred charts

At least three charts are required. Preferred set:

1. **Top 20 start stations:** horizontal bar chart; station name and trips.
2. **Weekday demand by hour:** heatmap or multi-line chart; weekdays across hours 0–23.
3. **Ride-duration distribution:** bar chart with ordered duration buckets.
4. **Member versus casual demand:** grouped/stacked bars by hour, day type, or weekday.
5. **Station net flow:** diverging horizontal bars with positive and negative `net_loss`.
6. **Weekly station demand/rank:** a trend chart for selected stations, only if the output supports a clear interpretation.

### 12.3 Chart quality rules

- Each chart needs title, axis labels, units, readable ticks, source note, and date range.
- Chart title should describe the measure and period, not claim causality.
- Use consistent station IDs/names from the station dimension.
- For station-flow plots, label the sign convention in the title or annotation.
- Include a note that net flow is inferred from trip events and is not real-time bike inventory.
- Do not fabricate placeholder data to make a chart render. If an output file is empty, report the failure and investigate.
- Save PNGs with deterministic names and sufficient resolution for a PDF.

---

## 13. Report and submission architecture

### 13.1 PDF report sections

The final report should contain:

1. Cover page: title, course/group details, contributors, submission date.
2. Executive summary: key measured findings, with counts and periods based on actual run data.
3. Problem statement and objectives.
4. Dataset source, selected months, citation, and schema.
5. System architecture and environment versions.
6. Data ingestion and preprocessing methodology.
7. Data quality assessment and exclusions.
8. HDFS implementation: directory tree, `fsck`, block-size and replication demonstration.
9. MapReduce jobs: algorithms, sample/full timings, counters, results.
10. Pig pipeline: operators used, built-in/UDF, route-pair output.
11. Hive implementation: external/managed/partitioned tables, Parquet/ORC, joins, aggregations and query outputs.
12. Charts and interpretation of demand, rider mix, commute peaks, duration, station flows, and weekly changes.
13. Rebalancing recommendations derived from station-flow and temporal patterns, with limitations.
14. Testing, validation, issues and resolutions.
15. Conclusion and future improvements.
16. References and appendices/evidence.

### 13.2 Evidence directory

At minimum retain:

- OS and WSL version;
- Java/Hadoop/Pig/Hive/Python version outputs;
- `jps` output showing expected daemons;
- NameNode and ResourceManager UI screenshots;
- HDFS directory listing and disk usage;
- `hdfs fsck` output demonstrating block metadata;
- block-size verification;
- replication change command/result and restored baseline;
- WordCount smoke test;
- MapReduce job output, counters, job IDs and timings for sample/full;
- Pig successful execution log and top route output;
- Hive DDL/table metadata, partitions, Parquet/ORC test evidence, and query outputs;
- chart files and their input result file references;
- report-generation log and final PDF.

Never use an empty screenshot placeholder or a screenshot from a different machine/version as evidence of the current run.

### 13.3 Final package

Submission bundle should contain source code, configuration templates, Pig/Hive scripts, tests, final PDF, charts, timing summaries, and concise evidence. Do not include the complete WSL HDFS data directories, huge virtual environments, or unnecessary duplicate raw archives unless the instructor explicitly requests them. Include a data manifest and clear instructions to retrieve the official source data.

---

## 14. Operational orchestration and command interfaces

### 14.1 Orchestration design

A top-level runner may coordinate phases, but each phase must remain independently executable. Recommended interface:

```bash
./scripts/download.sh
python3 scripts/preprocess.py --input data/raw/extracted --output data/normalized
python3 scripts/validate_data.py --input data/normalized/trips.tsv
./scripts/hdfs_setup.sh --mode sample
./scripts/run_mapreduce.sh --mode sample
./scripts/run_pig.sh --mode sample
./scripts/run_hive.sh --mode sample
# Repeat compute phases with --mode full after sample gates pass.
python3 scripts/build_charts.py
python3 scripts/build_report.py
```

These are target interfaces, not a command contract to blindly impose if the existing scripts expose different flags. Inspect current scripts and document their real options.

### 14.2 Idempotence

- Download script: skip an existing archive only after validating it; otherwise download to a temporary `.part` path and atomically rename after checksum/archive test.
- Preprocessor: write to a temporary output and replace destination only after validation succeeds; never mutate original source data.
- HDFS uploader: use predictable paths and avoid duplicate appends; write/replace only the targeted run directory.
- MapReduce/Pig: use run-specific output paths; preserve previous logs and timing rows.
- Hive load: overwrite or replace only the project's explicitly selected month partitions; never blindly append data on every run.
- Chart/report builders: regenerate derived artifacts from current outputs and write a build manifest.

### 14.3 Error handling

- Non-zero child process exit code must fail the calling script.
- Capture both stdout and stderr to an identified log file.
- Include command, start/end time, exit code, and input/output paths in logs.
- Do not hide failed commands behind `|| true` except for explicitly optional checks whose failure is separately recorded.
- On failure, keep partial outputs in a clearly named failed-run location or clean only known incomplete temporary files after preserving logs.

---

## 15. Testing and verification architecture

### 15.1 Unit tests

Create a small fixed fixture that exercises:

- valid member and casual trips;
- multiple start stations;
- multiple directed station pairs;
- exactly one-minute and exactly 24-hour duration boundaries;
- duration below one minute and above 24 hours;
- missing station IDs/names;
- invalid timestamps;
- duplicate ride IDs;
- invalid rider class;
- daylight-saving edge-case timestamps if relevant.

Expected outputs should be calculated manually and stored as assertions. Tests should not require Hadoop to run.

### 15.2 Local streaming tests

Run each mapper and reducer as ordinary Python processes over fixture data. Verify exact keys/values, numeric results, error handling, and counters/diagnostics. Test weighted averaging with mapper-like partial sums to ensure no unweighted mean-of-means bug.

### 15.3 Platform smoke tests

| Component | Smoke test | Success evidence |
|---|---|---|
| WSL2 | Ubuntu shell, version and resource check | Captured `wsl --list --verbose`, `uname`, memory/disk |
| HDFS | Put/get a small file | Identical checksum after round-trip |
| YARN/MapReduce | Hadoop WordCount example | Job success, output file, counters |
| Pig | Local-mode fixture, then Hadoop mode if supported | Expected fixture output and log |
| Hive Metastore | Initialize schema and list database | `schematool` info and SQL output |
| Hive Parquet | Insert/select small rows | Matching records and table storage metadata |
| Hive ORC | Insert/select small rows | Matching records and table storage metadata |
| End-to-end | Sample run through all engines | Expected result files and row counts |

### 15.4 Output validation

For each output file check:

- exists and is non-empty where expected;
- correct header/schema or explicitly headerless format;
- correct field count and delimiter;
- no malformed numeric fields;
- deterministic sort order where required;
- row counts within expected bounds;
- no duplicate key rows where output grain requires uniqueness;
- totals reconcile to input population;
- output metadata identifies its source manifest and run ID.

### 15.5 Reproducibility test

Run preprocessing twice on the same source inputs and compare normalized output checksums. Deterministic fields and sample selection should match. Run a smoke-test query twice and confirm identical values. If file ordering changes, compare canonical row hashes or sorted content rather than assuming byte-identical output is required from a distributed shuffle.

---

## 16. Performance and resource architecture

### 16.1 Resource constraints

The project is designed for a 16 GB RAM / limited SSD environment. Before full execution:

```bash
free -h
df -h "$HOME"
du -sh "$PROJECT_ROOT/data" "$PROJECT_ROOT/results" 2>/dev/null
```

Do not run Hive, Pig, and MapReduce jobs concurrently. Run sample first, then full one engine at a time. Keep Java heap/container sizes within the WSL memory cap and leave memory for Windows.

### 16.2 Timing methodology

- Use `/usr/bin/time -p` or a Python monotonic timer around the actual engine command.
- Capture wall-clock elapsed seconds.
- Record sample/full input rows and bytes, not elapsed time alone.
- Keep setup/download time separate from processing time.
- Distinguish job execution time from output retrieval, chart generation, or report generation.
- Do not compare runs across changed hardware/resource limits without noting the change.

### 16.3 Storage efficiency

- Preserve the original monthly ZIPs.
- Avoid keeping unnecessary repeated extracted and concatenated copies.
- Prefer Parquet for the main Hive fact table; it is columnar and useful for repeated analytical scans.
- Use ORC for the station dimension or another documented Hive table to satisfy the format requirement.
- Retain intermediate outputs only when they are required for grading, reproducibility, or evidence.

---

## 17. Interpretation and recommendation logic

### 17.1 Top stations

Rank by trip starts. State that this identifies trip-origin demand, not necessarily the number of docks or bikes installed at a station.

### 17.2 Member versus casual

Compare counts and shares by hour/day type. Ensure the denominator for any percentage is stated (hour total, day total, or full selected period). Avoid interpreting rider category as demographic information.

### 17.3 Commute peaks

Use weekday trips by local start hour. Compare morning and evening peaks without presuming they are commute trips for every rider. Seasonal/month variation should be considered because the source period spans three different months.

### 17.4 Duration distribution

Present the defined valid-duration buckets and separately report excluded short/long/out-of-range records. The plotted distribution must state whether it excludes duration anomalies.

### 17.5 Station rebalancing interpretation

`net_loss = starts - ends` over the selected window.

- Positive: net departure pressure inferred from trip events.
- Negative: net arrival pressure inferred from trip events.
- Near zero: relatively balanced aggregate trip flows.

A defensible recommendation must also examine time slices (for example, weekday morning vs evening), not only the three-month aggregate. Recommendations should be framed as candidate rebalancing priorities for further operational validation, not as exact bike movement counts. Trip starts/ends are not station inventory observations.

### 17.6 Weekly station changes

Use weekly demand ranks and, when helpful, absolute trip counts. A station falling in rank may still have rising absolute demand if total system demand rises faster. Explain rank and volume separately.

---

## 18. Risks, failure modes, and mitigations

| Risk | Impact | Detection | Mitigation |
|---|---|---|---|
| Archive URL/name changes | Ingestion failure or wrong period | Download error, manifest mismatch | Re-check official Citi Bike source and record exact archive URL |
| Monthly archive contains multiple files | Missing rows | Recursive file inventory and row counts | Discover all CSVs recursively; concatenate through controlled preprocessing |
| Source columns change | Schema corruption | Header validation | Explicit alias map and fail-fast unknown required columns |
| Timestamp timezone/DST ambiguity | Wrong hour/weekday/duration | Timestamp validation and anomaly count | Parse with `America/New_York`; document edge handling |
| Null delimiter inconsistency | Misaligned data in Pig/Hive | Field-count and null tests | One canonical `\\N` token and loader config |
| Duplicate or rerun ingestion | Inflated counts | Ride ID uniqueness, manifest totals | Idempotent writes and deduplication policy |
| Hadoop daemon not started after WSL restart | Jobs fail | `jps`, HDFS/YARN checks | Startup script/checklist; start SSH first if required |
| HDFS replication factor 2 on one DataNode | Under-replicated blocks | `fsck` | Explain single-node limit; restore replication 1 |
| Pig/Hadoop classpath conflict | Pig job fails | Full stack trace/version checks | Use documented compatible Pig binary and inspect classpath |
| Hive execution engine dependency missing | SQL execution fails | `set hive.execution.engine`, logs | Configure available supported engine (e.g. Tez) or test MR mode explicitly |
| Embedded Derby concurrency/lock | Hive metastore locked | Derby lock/error | Run one Hive client at a time or move to a standalone metastore |
| Low disk/RAM | Failed or slow full run | `df`, `free`, process memory | Sample first, sequential jobs, remove only reproducible intermediates |
| Hive dynamic partition rerun duplicates | Inflated data | Partition row counts | Overwrite/rebuild known partitions and verify counts |
| Mapper debug output corrupts stream | Wrong key/value records | Local mapper tests | Diagnostics to stderr only |
| Incorrect average from partial means | Biased average | Weighted fixture test | Aggregate sum and count, divide at reducer |
| Station name changes/collisions | Wrong labels | Station ID/name profile | Key by station ID and deterministic dimension mapping |
| Rebalancing claim overstates evidence | Misleading report | Review definition and time slices | Label flow as inferred, not inventory |
| PDF/chart generated from stale outputs | Wrong report | Output manifest/run ID | Build report only after validation and record input checksums |

---

## 19. Architectural decision records

The agent should maintain this section when a meaningful design choice changes.

| ID | Decision | Rationale | Consequence / verification |
|---|---|---|---|
| ADR-001 | Use WSL2 Ubuntu single-node pseudo-distributed Hadoop | Fits the available Windows laptop and academic requirements | Not a real multi-node cluster; replication limitation must be documented |
| ADR-002 | Use Citi Bike Jan–Mar 2024 archives | Three consecutive months satisfy the project scope | Verify archive availability and record checksums |
| ADR-003 | Use one 11-field canonical TSV contract | Ensures Python, Streaming, Pig and Hive agree | Field order/null/timezone tests are mandatory |
| ADR-004 | Keep timestamps in New York local business time and also store epoch milliseconds | Preserves human-readable source values and enables duration arithmetic | Handle DST explicitly |
| ADR-005 | Use deterministic hash-based sample | Repeatable sample/full workflow | Record hash method and selected fraction |
| ADR-006 | Use Python Hadoop Streaming for two MR jobs | Transparent and easy to test in the available environment | Ensure Hadoop Streaming is included and Python scripts are shipped |
| ADR-007 | Use Pig for top directed station-pair routes | Demonstrates Pig dataflow operators and complements Hive | Output must be machine-readable and sorted |
| ADR-008 | Use Hive external TSV, managed partitioned Parquet trips, and ORC station dimension | Demonstrates table ownership, partitioning, and columnar formats | Verify Hive execution engine and format read/write |
| ADR-009 | Define `net_loss = starts - ends` | Stable sign convention for interpreting flows | Positive means inferred net departures; negative means inferred arrivals |

If a decision is reversed, add a new row with the reason and date/version; do not silently rewrite history.

---

## 20. Definition of done / acceptance checklist

### Source and preprocessing

- [ ] Official source page and three archive URLs recorded.
- [ ] Three monthly archives downloaded and validated.
- [ ] ZIP checksums and retrieval metadata stored.
- [ ] All CSVs discovered and required source columns validated.
- [ ] Canonical 11-field schema produced.
- [ ] Timezone and DST logic documented and tested.
- [ ] Quality summary reconciles and identifies exclusions.
- [ ] Deterministic sample produced and reproducibility checked.

### HDFS

- [ ] HDFS and YARN start successfully.
- [ ] At least three project directories created.
- [ ] Full and sample input uploaded.
- [ ] Recursive listing and disk usage saved.
- [ ] `fsck` output with blocks/locations saved.
- [ ] Non-default 32 MiB block size demonstrated and verified.
- [ ] Replication command demonstrated, state recorded, baseline restored.

### MapReduce

- [ ] Job A station counts passes fixture tests.
- [ ] Job B weighted average passes fixture tests.
- [ ] Both jobs run on sample.
- [ ] Both jobs run on full data.
- [ ] Timings, counters, job IDs, output row counts and logs saved.

### Pig

- [ ] Script uses at least six required operators.
- [ ] Built-in function or UDF demonstrated.
- [ ] Duration calculation and 1–1440 minute filter verified.
- [ ] Directed station-pair counts computed.
- [ ] Top 20 sorted output stored and validated.
- [ ] Sample and full execution evidence saved.

### Hive

- [ ] External table created over canonical TSV.
- [ ] Managed table created.
- [ ] Month-partitioned Parquet table populated.
- [ ] ORC table created and tested.
- [ ] External-to-managed load verified.
- [ ] At least one station join executed.
- [ ] GROUP BY with aggregation executed.
- [ ] CASE-based member/casual query executed.
- [ ] Weekly ranking query executed.
- [ ] All required result TSVs exported and validated.

### Analysis and report

- [ ] At least three charts generated from actual Hive/Pig outputs.
- [ ] Top station, rider mix, commute peak, duration, station flow, and weekly demand questions addressed.
- [ ] Rebalancing suggestions are based on measured flow/time-window outputs and include limitations.
- [ ] Execution timings distinguish sample and full data.
- [ ] Dataset citation and access date included.
- [ ] Screenshots/logs support technology claims.
- [ ] PDF opens and its numbers match source outputs.
- [ ] Source code and run instructions are included in submission package.

A checkbox may be marked complete only when the corresponding artifact or evidence exists and has been reviewed.

---

## 21. Authoritative technical references

Use official project documentation for installation/runtime issues and cite the dataset source in the report.

- Citi Bike System Data: <https://citibikenyc.com/system-data>
- Hadoop 3.4.2 single-node setup: <https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-common/SingleCluster.html>
- Hadoop 3.4.2 cluster configuration: <https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-common/ClusterSetup.html>
- Hadoop 3.4.2 HDFS user guide: <https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html>
- Apache Pig releases and compatibility notes: <https://pig.apache.org/releases.html>
- Apache Pig project overview: <https://pig.apache.org/>
- Apache Hive downloads/releases: <https://hive.apache.org/downloads.html>
- Apache Hive manual installation: <https://hive.apache.org/docs/latest/admin/manual-installation/>
- Apache Hive configuration properties: <https://hive.apache.org/docs/latest/user/configuration-properties/>
- Apache HiveServer2: <https://hive.apache.org/docs/latest/admin/setting-up-hiveserver2/>

**Reference note:** The software versions stated in this architecture are the target versions recorded by this project. At implementation time, check the relevant release notes and compatibility matrix before changing versions. In particular, do not upgrade Hive independently of its supported Java, Hadoop, and execution-engine dependencies.

---

## 22. Final operating instruction for the AI agent

Before making code changes, summarize the repository's current state against this architecture. Then implement in small phases in the order defined in Section 6. For each phase:

1. State the intended change and exact files to be touched.
2. Inspect current implementations before editing.
3. Make the smallest coherent change that preserves existing working behavior.
4. Run targeted tests and capture command output.
5. Validate the resulting files/data rather than relying on a zero exit code alone.
6. Update README, `project.md`, this `architecture.md`, and evidence only when the underlying fact or implementation actually changed.
7. Report what is implemented, what is tested, what remains blocked, and which evidence file proves each claim.

Never claim that a full-data MapReduce, Pig, or Hive job succeeded until it has run against the real downloaded Citi Bike data and its outputs have been inspected. Never fabricate timings, station rankings, rider comparisons, charts, screenshots, or report findings. Preserve the integrity of the data, code, and evidence throughout the project.
