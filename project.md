# N6 Bike Sharing Demand Analysis — AI Agent Project Context

> **Purpose of this file:** This is the project-wide context layer and operating contract for any AI coding agent, developer, or teammate working on this repository. Read it before changing code, running commands, interpreting results, or writing the report. Treat it as the primary project brief. Keep it updated when a decision, schema, command, or deliverable changes.

**Project type:** Academic Big Data / Data Engineering assignment  
**Project name:** N6 — Bike Sharing Demand Analysis  
**Domain:** Citi Bike NYC public trip data  
**Primary platform:** Windows + WSL2 Ubuntu, single-node pseudo-distributed Hadoop  
**Required technologies:** HDFS, Hadoop MapReduce, Apache Pig, Apache Hive  
**Supporting technologies:** Python, Bash, Parquet, ORC, Matplotlib, PDF reporting  
**Dataset window selected:** January–March 2024 (three monthly datasets)  
**Primary time zone for analysis:** `America/New_York`  
**Status at context-file creation:** Environment and implementation plan documented; do not assume that real data has been downloaded or that the stack has been successfully executed until logs/evidence prove it.

---

## 1. Agent role and non-negotiable working rules

You are the engineering agent responsible for helping build, test, document, and package this project. Work incrementally and leave the repository in a runnable, understandable state.

### 1.1 Read-first workflow

1. Read this `project.md` completely.
2. Inspect the existing repository tree before editing anything. Preserve useful existing work.
3. Read `README.md`, shell scripts, Python scripts, Pig Latin, Hive SQL, and configuration files before proposing replacements.
4. Compare actual file schemas and command-line interfaces with the contracts in this document. If they differ, reconcile deliberately and update this file; do not silently create two competing schemas.
5. Check the current machine state before installing or formatting anything: OS, WSL version, Java, Hadoop, Pig, Hive, HDFS daemons, free RAM, and disk space.
6. Run a small smoke test before a full-data job. Do not launch all heavy jobs together on the laptop.
7. Capture commands, timestamps, exit codes, logs, input row counts, and output row counts.
8. Update the README and this context file when setup or execution changes.

### 1.2 Truthfulness and data integrity

- Never invent dataset rows, output metrics, timings, job counters, charts, screenshots, citations, or successful test results.
- Clearly distinguish **planned**, **implemented**, **smoke-tested**, and **successfully executed on real data**.
- A command returning without a visible error is not sufficient proof if its output, exit code, or expected artifact was not checked.
- Use actual source data for final analysis. Synthetic data is permitted only for isolated smoke tests and must be labelled synthetic.
- Keep raw downloaded archives immutable. Write normalized data to a separate directory.
- Preserve failed-run logs. Do not overwrite the only copy of evidence.
- Do not delete HDFS data, reformat the NameNode, or overwrite a user's files without an explicit backup and a clear reason.
- Never run `hdfs namenode -format` as a routine fix. It is only for initializing a brand-new cluster.
- Do not use `sudo` for project scripts or data processing unless system-level installation is genuinely required.

### 1.3 Coding standards

- Prefer small, testable scripts with clear CLI arguments and helpful error messages.
- Use `set -euo pipefail` in Bash scripts where appropriate.
- Quote shell variables and paths; support paths containing spaces where practical.
- Log versions and runtime configuration in each execution record.
- Make preprocessing deterministic and idempotent.
- Use UTF-8 and explicit delimiters/encodings.
- Do not commit large raw datasets, Hadoop data directories, virtual environments, or generated bulky artifacts to source control.
- Include comments for non-obvious transformations and configuration choices.
- Add validation for missing columns, invalid timestamps, invalid durations, empty input, duplicate ride IDs, and failed subprocesses.

---

## 2. Project objective

Build a reproducible Big Data workflow that processes three months of Citi Bike trip data and answers practical demand and bike-rebalancing questions using Hadoop ecosystem tools.

The project must demonstrate both the **technology requirements** and the **business analysis**. It is not enough to write SQL or generate charts in Python: the report must show evidence that HDFS, MapReduce, Pig, and Hive were actually used.

### 2.1 Questions the final project must answer

1. Which 20 start stations have the highest trip demand?
2. How does demand differ between `member` and `casual` riders?
3. What are the weekday commute peaks by hour?
4. What does the ride-duration distribution look like, including unusually short and long rides?
5. Which stations show net bike departures versus arrivals, and what rebalancing actions are suggested?
6. How does station demand change week by week?

Separate observations from recommendations. Recommendations must be traceable to actual station-flow and temporal-demand outputs, not guesses.

### 2.2 Scope boundaries

**In scope:**
- Downloading and processing three consecutive monthly Citi Bike trip datasets.
- Data profiling, cleaning, normalization, and a documented quality summary.
- HDFS storage, file/block inspection, replication-setting demonstration, and a non-default block-size demonstration.
- At least two Hadoop MapReduce jobs.
- At least six Pig operators and a Pig built-in function or UDF.
- Hive external and managed tables, a month-partitioned table, Parquet or ORC storage, a join, and grouped aggregation.
- At least three charts generated from Hive/Pig outputs.
- Execution timing, evidence screenshots, code, and a final PDF report.

**Out of scope unless explicitly requested:**
- A production multi-node cluster.
- Real-time streaming or live bike availability.
- Predictive machine learning, routing optimization, or a deployed web application.
- Claims about actual inventory of bikes/docks. Trip data provides inferred flows, not verified station inventory.

---

## 3. Dataset and source of truth

### 3.1 Official source

Use the official Citi Bike System Data page as the dataset citation and discovery source:

- Official page: <https://citibikenyc.com/system-data>
- Data archive host: <https://s3.amazonaws.com/tripdata/>

Selected monthly archive URLs:

```text
https://s3.amazonaws.com/tripdata/202401-citibike-tripdata.csv.zip
https://s3.amazonaws.com/tripdata/202402-citibike-tripdata.csv.zip
https://s3.amazonaws.com/tripdata/202403-citibike-tripdata.csv.zip
```

The actual source page and archive metadata must be checked at download time. If an archive URL is unavailable or the naming convention changes, use the official source page to find the correct file and record the final URL and download date. Do not silently substitute a different month.

### 3.2 Raw-data handling

- Save original ZIP files under `data/raw/zips/` (or the repository's documented equivalent).
- Extract without modifying source CSVs under `data/raw/extracted/`.
- Keep a manifest containing archive name, source URL, retrieval timestamp, byte size, checksum (SHA-256), extracted file names, and row counts where available.
- Expect monthly archives to contain one or more CSV files. Do not assume one CSV per archive; discover files recursively.
- Support common Citi Bike column names, including `ride_id`, `rideable_type`, `started_at`, `ended_at`, `start_station_name`, `start_station_id`, `end_station_name`, `end_station_id`, `start_lat`, `start_lng`, `end_lat`, `end_lng`, and `member_casual`. Extra columns may be preserved in raw data but need not enter the core analytical schema.
- Validate header names before processing. Do not infer column positions from a fixed CSV order.

### 3.3 License and citation

Include a dataset citation in the final report referencing Citi Bike System Data and the exact months used. Record the access date. Do not imply ownership of the data.

---

## 4. Target environment and resource limits

### 4.1 Intended local environment

The setup guide for this project targets:

| Component | Target |
|---|---|
| Host OS | Windows 10/11 |
| Linux environment | WSL2, Ubuntu 22.04 LTS |
| Java | OpenJDK 17 |
| Hadoop | 3.4.2 |
| Pig | 0.18.0 |
| Hive | 4.1.0 |
| Python | Python 3 |
| Cluster mode | Single-node pseudo-distributed |
| HDFS replication baseline | 1 |
| Default HDFS block size configured for the cluster | 64 MiB |
| Assignment demonstration block size | 32 MiB on selected uploads |
| Main analysis timezone | America/New_York |

These are target versions, not proof of compatibility on every installation. The agent must verify actual installed versions and run compatibility smoke tests. Hive/Pig runtime failures must be diagnosed using full stack traces and classpaths; do not randomly swap JARs or claim success from version commands alone.

### 4.2 Laptop-aware resource policy

The intended laptop has 16 GB RAM and limited local SSD capacity. A conservative starting point is:

- WSL2 memory cap: about 8 GB, adjustable after measuring actual use.
- WSL2 processors: 4, if available.
- Keep several GB available to Windows.
- Configure YARN and MapReduce containers conservatively (for example, 512–1024 MB per container initially).
- Do not run multiple heavy Hive, Pig, and MapReduce jobs concurrently.
- Check `df -h`, `free -h`, and Windows/WSL disk usage before downloading/extracting all archives.
- Prefer the Linux filesystem under `/home/<user>/...` for HDFS and active processing. Avoid running the cluster directly from `/mnt/c` because cross-filesystem I/O can be slower.
- Keep only necessary copies of extracted CSVs and intermediate data. Preserve raw archives, but delete reproducible temporary files only after confirming the required evidence is safe.

### 4.3 Service lifecycle

Document the commands used to start and stop services. Typical Hadoop commands are:

```bash
start-dfs.sh
start-yarn.sh
jps
stop-yarn.sh
stop-dfs.sh
```

In WSL, ensure the SSH service is running before invoking Hadoop start scripts:

```bash
sudo service ssh start
```

Do not assume Linux services automatically start after every WSL restart. Include startup checks in the run instructions.

---

## 5. Canonical repository layout

Use this layout unless the existing repository already has an equivalent clean structure. If adapting an existing structure, update this section to the real paths and keep a single source of truth.

```text
N6_Bike_Sharing/
├── project.md                  # This AI-agent context and project contract
├── README.md                   # Human setup/run guide
├── requirements.txt            # Python dependencies
├── .gitignore
├── config/
│   ├── project.env.example     # Paths and non-secret settings
│   └── versions.txt            # Captured installed versions
├── data/
│   ├── raw/
│   │   ├── zips/               # Original monthly ZIPs
│   │   └── extracted/          # Extracted original CSVs
│   ├── normalized/             # Canonical normalized TSV/CSV/Parquet
│   └── sample/                 # Deterministic sample data
├── scripts/
│   ├── download.sh
│   ├── preprocess.py
│   ├── validate_data.py
│   ├── hdfs_setup.sh
│   ├── run_mapreduce.sh
│   ├── run_pig.sh
│   ├── run_hive.sh
│   ├── collect_evidence.sh
│   └── run_all.sh
├── mapreduce/
│   ├── mapper.py
│   ├── reducer.py
│   └── README.md
├── pig/
│   └── routes.pig
├── hive/
│   ├── 01_tables.sql
│   ├── 02_load.sql
│   └── 03_analysis.sql
├── tests/
│   ├── fixtures/
│   ├── test_preprocess.py
│   └── test_outputs.py
├── results/
│   ├── mapreduce/
│   ├── pig/
│   ├── hive/
│   └── manifests/
├── logs/
│   ├── setup/
│   ├── mapreduce/
│   ├── pig/
│   └── hive/
├── evidence/
│   ├── screenshots/
│   ├── hdfs/
│   ├── timings/
│   └── environment/
├── charts/
├── report/
│   └── build_report.py
└── dist/                       # Final submission package
```

Do not create duplicate files just because a folder name differs. First inspect the actual repository and adapt these paths consistently.

---

## 6. Canonical data contract

A core requirement of this project is consistency across Python preprocessing, Hadoop Streaming, Pig, and Hive. All consumers must agree on field order, names, units, null representation, time zone, and delimiter.

### 6.1 Logical trip schema

The logical canonical trip record should include:

| Field | Type | Meaning |
|---|---|---|
| `ride_id` | string | Unique trip identifier |
| `started_at` | timestamp/string | Original trip start local timestamp |
| `ended_at` | timestamp/string | Original trip end local timestamp |
| `start_station_id` | string | Start station identifier |
| `start_station_name` | string | Start station display name |
| `end_station_id` | string | End station identifier |
| `end_station_name` | string | End station display name |
| `member_casual` | string | Rider category: `member` or `casual` |
| `start_ms` | BIGINT | Start instant represented as epoch milliseconds |
| `end_ms` | BIGINT | End instant represented as epoch milliseconds |
| `month` | string | Partition key in `YYYY-MM` format |

The canonical delimited interchange format should use **11 tab-separated fields in the exact order above**, with a documented null token (prefer an empty field or `\\N`, used consistently). Do not insert unescaped tabs/newlines into text fields. If an existing preprocessing script uses different internal names such as `started_ms`/`ended_ms` or `source_month`, either normalize it to this contract or document and consistently map it at every boundary. Never allow silent column-order drift.

### 6.2 Timestamp and duration rules

- Citi Bike timestamps represent New York local time. Parse them consistently using the `America/New_York` time zone.
- Preserve original timestamp strings for auditability.
- Convert to epoch milliseconds only after applying the New York time-zone interpretation.
- Handle daylight-saving ambiguous/nonexistent local times explicitly and count any affected records. Do not quietly reinterpret naive local timestamps as UTC.
- Calculate duration in minutes as `(end_ms - start_ms) / 60000.0`.
- Keep precision as a floating-point value for analysis; round only for presentation.
- `started_at` is the source for hour, weekday, month, and week grouping. Use New York local calendar time for commute analysis.

### 6.3 Quality rules

At minimum, calculate and report:

- Total raw rows by month.
- Rows missing `ride_id`, start/end timestamps, start station ID, end station ID, or rider category.
- Duplicate `ride_id` count.
- Invalid/unparseable timestamps.
- Trips with `end_ms <= start_ms`.
- Duration under one minute.
- Duration over 24 hours.
- Unknown rider-category values.
- Missing station names/IDs.

Keep a quality summary before and after filtering. Do not discard records without recording how many were removed and why.

**Project-specific analysis filters:**
- Pig duration-quality exercise: identify and exclude trips shorter than 1 minute or longer than 24 hours from the clean-duration analysis.
- MapReduce average-duration analysis: use the same valid-duration bounds so results can be compared consistently.
- Retain raw and normalized source records separately; analytical exclusions must not mutate raw files.
- Station-demand counts may use a clearly defined trip inclusion rule. State that rule beside the output and in the report.

### 6.4 Deterministic sample

Create a stable sample (for example, a deterministic 1% sample selected by hashing `ride_id`). The same input must produce the same sample across runs. Store its method and seed/hash approach in the manifest. The sample is for smoke tests and sample-vs-full runtime comparisons, not the final headline findings.

---

## 7. HDFS implementation requirements

### 7.1 Required HDFS directory structure

Create at least three HDFS directories; the preferred structure is:

```text
/user/<linux-user>/n6_bike/
├── raw/
├── sample/
├── clean/
├── output/
└── warehouse/
```

Use stable paths and write them once in a shared configuration file. Avoid hard-coding a username in multiple scripts.

### 7.2 Required evidence and commands

Capture command output to files under `evidence/hdfs/`:

```bash
hdfs dfs -mkdir -p /user/$USER/n6_bike/{raw,sample,clean,output,warehouse}
hdfs dfs -ls -R /user/$USER/n6_bike
hdfs dfs -du -h /user/$USER/n6_bike
hdfs fsck /user/$USER/n6_bike -files -blocks -locations
```

Demonstrate a non-default block size (32 MiB) on a specific upload, for example:

```bash
hdfs dfs -D dfs.blocksize=33554432 -put <local-file> \
  /user/$USER/n6_bike/raw/
```

Verify the actual block size using `hdfs fsck` or NameNode metadata. Do not claim the configuration worked unless the output confirms it.

### 7.3 Replication demonstration and single-node limitation

- Baseline replication should be 1 for a single DataNode.
- Demonstrate changing the requested replication factor on a test file, capture the command and resulting `fsck` state, then restore replication to 1.
- A single DataNode cannot provide two independent physical replicas. If replication is changed to 2, HDFS may show an under-replicated block or a replication request that cannot be satisfied. Document this limitation transparently; do not claim two physical replicas exist.
- If the assignment evaluator requires a successfully satisfied factor of 2, the environment needs at least two DataNodes. Do not simulate that result.

Example demonstration (use a small test file):

```bash
hdfs dfs -setrep 2 /user/$USER/n6_bike/raw/<test-file>
hdfs fsck /user/$USER/n6_bike/raw/<test-file> -files -blocks
hdfs dfs -setrep 1 /user/$USER/n6_bike/raw/<test-file>
```

Capture the resulting state and explain the single-DataNode limitation.

---

## 8. Hadoop MapReduce requirements

Implement at least **two distinct MapReduce analytics**. Python Hadoop Streaming is acceptable for this project if Java MapReduce is not required by the course rubric.

### Job 1 — Trips per start station

**Input:** canonical normalized trips.  
**Mapper output:** `(start_station_id, 1)` for valid trips with a non-null start station ID.  
**Reducer output:** `start_station_id, trip_count`.  
**Validation:** sum of station counts must equal the number of included trips with a start station ID, subject to the documented filter.

Suggested output path:

```text
/user/<user>/n6_bike/output/mr_station_counts
```

### Job 2 — Average ride duration by start hour and rider type

**Input:** canonical normalized trips.  
**Key:** `(start_hour, member_casual)`.  
**Mapper value:** duration milliseconds and count (or duration minutes and count).  
**Reducer:** compute weighted average and total record count. Do not average mapper averages without weighting by counts.  
**Filters:** valid timestamps, known rider category, and duration from 1 minute through 24 hours inclusive (clearly state endpoint treatment).  
**Output:** hour, rider category, average duration minutes, trip count.

Suggested output path:

```text
/user/<user>/n6_bike/output/mr_avg_duration
```

### Execution requirements

- Run both jobs on the deterministic sample first.
- Run both jobs on the full normalized dataset after sample validation.
- Record elapsed wall-clock time with `/usr/bin/time -p` or an equivalent reliable timer.
- Capture Hadoop counters, input/output paths, job IDs, exit codes, and log files.
- Ensure output paths are unique or safely cleaned before reruns; never delete unrelated HDFS directories.
- Use a combiner only when the operation is mathematically safe. Sum/count aggregation is safe when represented correctly.
- Provide a small test fixture with known expected results and test mapper/reducer behavior locally before submitting to Hadoop.

### Timing record format

Store a CSV or TSV with at least:

```text
job_name,run_type,input_rows,start_time,end_time,elapsed_seconds,
map_input_records,reduce_input_records,output_records,exit_code,notes
```

Use `run_type` = `sample` or `full`. Do not compare runtimes without recording dataset size and machine/configuration context.

---

## 9. Apache Pig requirements

The Pig program must visibly demonstrate at least six operators from the course list and a built-in function or a UDF.

### Required operator coverage

Aim to use all of the following where appropriate:

- `LOAD`
- `FOREACH`
- `FILTER`
- `GROUP`
- `JOIN`
- `ORDER`
- `LIMIT`
- `DISTINCT`

Built-in examples include `LOWER`, `COUNT`, `MAX`, `FLATTEN`, and string functions. Use functions only where their input types are supported by the installed Pig version. If a UDF is introduced, include source code, registration command, and a unit/smoke test.

### Required Pig analyses

1. Load the canonical normalized trips from HDFS.
2. Derive ride duration in minutes.
3. Filter trips shorter than 1 minute and longer than 24 hours for the duration-quality analysis.
4. Normalize rider-category text and handle missing station identifiers/names.
5. Group by `(start_station_id, end_station_id)` and count trips.
6. Order by route count descending and retain the top 20 start/end station pairs.
7. Where practical, join station names or a station lookup to produce interpretable output.

### Pig output contract

Save a machine-readable delimited result with a header/schema description, not only console output. Store logs and the script version used. Validate that route-pair counts are non-negative integers and top-20 ordering is descending.

---

## 10. Apache Hive requirements

Hive must demonstrate all of the following:

1. An **external table** over normalized/raw input.
2. A **managed table**.
3. A **month-partitioned table**.
4. Parquet or ORC storage (prefer a partitioned Parquet trips table and an ORC station dimension/summary table, unless environment compatibility requires another documented choice).
5. At least one join.
6. A query using `GROUP BY` and aggregation.
7. A rider-type comparison using `CASE` or equivalent conditional aggregation.
8. Weekly station ranking using a window function such as `RANK()` or `DENSE_RANK()` when supported.

### Suggested logical tables

- `n6_bike.raw_trips_external`: external table over the normalized TSV directory.
- `n6_bike.trips`: managed Parquet table partitioned by `month`.
- `n6_bike.stations`: managed ORC station lookup/dimension table, with one stable row per station ID after documented deduplication.

Use explicit column definitions, delimiters, null handling, and partition column ordering. Verify a small number of records after loading. Dynamic partition settings must be set deliberately. Avoid loading a duplicate month or appending the same input twice on rerun.

### Required Hive analysis outputs

Write results to stable HDFS locations and retrieve them to `results/hive/`:

| Output file | Required content |
|---|---|
| `top_stations.tsv` | Top 20 start stations by trip count |
| `hourly_rider_mix.tsv` | Hourly member and casual counts (and/or shares) |
| `weekday_hourly_demand.tsv` | Weekday demand by local hour |
| `duration_distribution.tsv` | Counts in documented duration buckets |
| `station_flows.tsv` | Starts, ends, and net flow per station |
| `weekly_station_rank.tsv` | Weekly station demand and rank |
| `quality_summary.tsv` | Monthly raw/valid/invalid counts and exclusion categories |

The Hive SQL must include at least one join between trips and station lookup data, and at least one grouped aggregation. Use deterministic sorting for report-ready outputs.

### Interpretation of station flow

Define `net_loss = starts - ends` (or another explicitly named sign convention) and use it consistently. Positive net loss means more trips start than end at that station during the chosen period—an inferred net departure pressure. Negative net loss means more trips end there—an inferred net arrival pressure. This is not a direct count of bikes physically available. Rebalancing suggestions must consider time windows (e.g., weekday morning versus evening), not only the three-month aggregate.

---

## 11. Charts and visual communication

Generate at least **three charts from Hive/Pig result files**. The preferred set is five:

1. Top 20 start stations — horizontal bar chart.
2. Weekday demand by hour — heatmap or line chart.
3. Ride-duration distribution — bar chart using documented buckets.
4. Member versus casual demand — grouped/stacked bar chart by hour or day type.
5. Station net flow — diverging bar chart showing net departures and arrivals.

Chart requirements:

- The chart must be derived from a real Hive/Pig output file, not manually typed values.
- Include title, axis labels, units, readable tick labels, and a source note.
- Use consistent station labels and documented sorting.
- Avoid misleading axes and misleading percentages. Distinguish counts from shares.
- Save PNGs in `charts/` and include the input result file and generation command in a manifest or log.
- If output is missing, fail with an informative message rather than rendering an empty or fabricated chart.

---

## 12. Final report and submission package

Produce a polished PDF report plus source code and evidence. The report must describe what was actually run, not only what was planned.

### Required report sections

1. Title page and project/team details (leave placeholders rather than inventing names or roll numbers).
2. Abstract and objectives.
3. Dataset source, date range, download/access date, and data citation.
4. System architecture and WSL2/Hadoop environment.
5. Data dictionary, preprocessing, time-zone rules, and quality results.
6. HDFS directory structure, block-size evidence, fsck evidence, and replication-setting demonstration with single-node caveat.
7. MapReduce algorithms, sample/full timings, counters, and actual output summaries.
8. Pig operators, transformations, top-20 route results, and output evidence.
9. Hive table types, partitioning, storage formats, joins, aggregations, and query results.
10. At least three result charts with interpretation.
11. Answers to the business questions.
12. Limitations, including single-node performance, inferred station flows, and data-quality caveats.
13. Conclusion and possible improvements.
14. References and appendices (commands, selected logs, screenshots, code inventory).

### Required submission files

- `report/N6_Bike_Sharing_Report.pdf`
- Complete scripts and SQL/Pig source.
- `README.md` and this `project.md`.
- `requirements.txt` or environment specification.
- Execution logs and timing table.
- HDFS evidence and screenshots.
- At least three charts.
- A manifest listing files included in the final ZIP.

The final ZIP should exclude raw archives unless the instructor explicitly requires them. Include source data citation and checksums/manifest instead when appropriate.

---

## 13. Validation and acceptance criteria

The project is complete only when the applicable checks below pass and the evidence is saved.

### Environment

- [ ] WSL reports version 2 for the Ubuntu distribution.
- [ ] `java -version`, `hadoop version`, `pig -version`, and `hive --version` are recorded.
- [ ] Hadoop HDFS daemons start and stop cleanly.
- [ ] HDFS web UI and ResourceManager UI are reachable locally, where enabled.
- [ ] Hadoop WordCount example completes and its output is read back.
- [ ] Pig local-mode smoke test completes.
- [ ] Pig Hadoop-mode smoke test completes, or a precise compatibility blocker is documented.
- [ ] Hive metastore initializes and a simple query completes.
- [ ] Parquet and ORC create/insert/select smoke tests complete.

### Data

- [ ] Three intended monthly archives are obtained from the official source.
- [ ] Archive checksums and file names are recorded.
- [ ] CSV schemas are inspected; all required fields are validated.
- [ ] Canonical schema and units are consistent across tools.
- [ ] Monthly row counts and quality counts are generated.
- [ ] Deterministic sample is generated and reproducible.
- [ ] No raw data has been overwritten.

### HDFS

- [ ] At least three project directories exist in HDFS.
- [ ] HDFS recursive listing is saved.
- [ ] `fsck` output with file/block details is saved.
- [ ] Non-default block-size upload is verified.
- [ ] Replication change is demonstrated and its physical limitations are reported accurately.

### Analytics

- [ ] Two MapReduce jobs run on sample and full data.
- [ ] MapReduce outputs pass known-result or consistency tests.
- [ ] Sample/full runtime and counters are recorded.
- [ ] Pig uses at least six required operators and at least one built-in function or UDF.
- [ ] Pig filters duration bounds and produces top 20 route pairs.
- [ ] Hive external and managed tables exist.
- [ ] Hive partitioned Parquet or ORC table exists and contains the intended monthly partitions.
- [ ] Hive runs a join, `GROUP BY`, and aggregation.
- [ ] Hive output files are retrieved and validated.
- [ ] At least three charts are generated from actual query outputs.

### Submission

- [ ] PDF report is generated and opens successfully.
- [ ] Report contains actual results and citations.
- [ ] Screenshots/logs support the claims in the report.
- [ ] Source code runs from documented commands on the target environment.
- [ ] Final ZIP contains the intended deliverables and excludes bulky temporary files.

Do not mark a checkbox complete until its evidence path or test log is known.

---

## 14. Recommended implementation sequence

Execute in this order. Keep each phase small and verify it before proceeding.

### Phase 0 — Repository and environment audit

- Inspect repository and identify existing scripts.
- Capture OS, WSL, CPU, RAM, disk, Java, Hadoop, Pig, and Hive versions.
- Validate SSH and Hadoop service lifecycle.
- Save environment output under `evidence/environment/`.

### Phase 1 — Download and preprocess

- Download the three official monthly archives.
- Create checksum/download manifest.
- Extract safely and inspect headers.
- Implement/repair canonical preprocessing.
- Generate full normalized data, deterministic sample, and monthly quality summary.
- Run preprocessing tests on tiny synthetic fixtures with known results.

### Phase 2 — HDFS

- Create required directory tree.
- Upload sample and inspect it.
- Verify delimiter/row count.
- Demonstrate non-default block size and replication-setting change on a small test file.
- Save recursive listing and fsck output.

### Phase 3 — MapReduce

- Test mapper/reducer locally against fixtures.
- Run sample jobs and validate outputs.
- Run full jobs one at a time.
- Save logs, counters, timing, and result manifests.

### Phase 4 — Pig

- Run Pig on sample first.
- Verify each required operator is executed and output is non-empty.
- Validate duration filtering and top-20 route ordering.
- Run on full data and collect result files/logs.

### Phase 5 — Hive

- Initialize/verify metastore.
- Create external and managed tables.
- Load a small sample and verify columns/types.
- Create monthly partitioned Parquet/ORC table.
- Run required analytics on sample, then full data.
- Retrieve stable outputs to local `results/hive/`.

### Phase 6 — Charts and reporting

- Validate all result files and schemas.
- Generate at least three charts (preferably five).
- Interpret findings with exact values from outputs.
- Generate PDF report and verify page layout, charts, tables, citations, and evidence.

### Phase 7 — Final reproducibility check

- Run documented commands from a clean shell/session.
- Confirm no script depends on an untracked local path or manually created file.
- Confirm output manifests and report agree.
- Package source, report, evidence, and charts.

---

## 15. Agent execution protocol and reporting format

For each implementation task, the agent should report:

1. **Changed:** files created or modified.
2. **Why:** requirement addressed.
3. **Command(s):** exact command(s) to reproduce.
4. **Verification:** test performed and its actual result.
5. **Evidence:** log/output/artifact path.
6. **Remaining:** known issue or next dependency.

Before a large run, estimate storage from observed file sizes and avoid running jobs concurrently on the single-node laptop.

If a task fails:

- Preserve the full error log.
- Identify the failing layer (WSL, Java, HDFS, YARN, Streaming, Pig parser/runtime, Hive metastore, Hive execution engine, SQL, or data schema).
- Reproduce with the smallest sample possible.
- Fix the root cause, not just suppress the error.
- Add a regression test or a documented validation step.

Never claim a phase is complete solely because its scripts exist.

---

## 16. Configuration and portability rules

- Centralize paths and settings in a `.env`/configuration file with an example template. Do not store credentials or secrets in the repository.
- Resolve the Linux username dynamically (for example, `whoami`) where possible.
- Use one canonical HDFS base path, configurable as `HDFS_BASE=/user/$USER/n6_bike`.
- Keep local paths configurable, with a default rooted at the repository directory.
- Use explicit date range and timezone configuration:

```text
DATA_MONTHS=2024-01,2024-02,2024-03
TIMEZONE=America/New_York
SAMPLE_FRACTION=0.01
DURATION_MINUTES_MIN=1
DURATION_MINUTES_MAX=1440
HDFS_BLOCK_SIZE_BYTES=33554432
HDFS_REPLICATION=1
```

- Ensure SQL output paths are configured and unique.
- Ensure scripts can be re-run without accidental duplicate rows or stale output contamination.
- Document every version-specific workaround and avoid hidden changes to Hadoop/Hive/Pig JAR directories.

---

## 17. Important analytical caveats

- Citi Bike trip records describe completed trips, not direct station inventory snapshots.
- `starts - ends` is an inferred net departure flow, not the number of bikes physically missing.
- Trip demand and station names can change over time; station identifiers should be the primary join key.
- Stations with missing or changing IDs/names need explicit treatment.
- Monthly datasets may have different row counts and quality characteristics.
- A three-month dataset does not establish a full-year or seasonal pattern.
- Commute peaks should be analysed on weekdays separately from weekends and holidays when possible.
- Use local New York calendar time for hour/day analysis and state it in the report.
- Extreme ride durations may be legitimate but should be separated from the core duration analysis according to the documented assignment filter.
- A single-node WSL2 setup demonstrates the Hadoop ecosystem but does not provide multi-node fault tolerance or production-scale performance.

---

## 18. Definition of done

The project is done when a new reader can use only the repository's README, this context file, and the included source/configuration files to understand the design, reproduce the pipeline on the documented WSL2 environment, inspect authentic evidence for each required technology, trace every chart and report claim to an output file, and identify all limitations without needing undocumented assumptions.

**Final principle:** correctness, reproducibility, and honest evidence are more important than appearing to have completed every technology step. If a compatibility issue prevents a required operation, document the exact blocker and the evidence rather than fabricating a successful result.
