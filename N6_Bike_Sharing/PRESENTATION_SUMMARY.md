# N6 Bike Sharing — Big Data Analytics Presentation Summary

**Dataset:** NYC Citi Bike Q1 2024 (`202401`, `202402`, `202403`)  
**Total Raw Records:** `6,672,881`  
**Total Valid Records (1–1440 min):** `6,670,759` (`2,122` invalid duration records filtered)  
**GitHub Repository:** https://github.com/abhishekkamble12/MDM_PA

---

## 1. Pipeline Execution & Verification

| Phase | Component | Status | Key Output / Evidence |
| --- | --- | --- | --- |
| **Phase 1** | Download & Preprocessing | Complete | `data/full/*.tsv` (6,672,881 rows), `data/sample/*.tsv` (66,729 rows), `logs/dataset_sha256.txt` |
| **Phase 2** | HDFS Storage | Complete | 32 MB block size (`dfs.blocksize=33554432`), `setrep 2` -> `1` test, `fsck` `HEALTHY` (6 files, 35 blocks) |
| **Phase 3** | Hadoop MapReduce (Streaming) | Complete | `mr_station_{sample,full}.tsv`, `mr_duration_{sample,full}.tsv` |
| **Phase 4** | Apache Pig 0.17.0 | Complete | Top 20 routes (`results/pig_top20.tsv`) |
| **Phase 5** | Apache Hive 4.2.1 | Complete | Parquet `trips` (partitioned by `month`), ORC `stations`, 7 analytical queries (`results/*.tsv`) |
| **Phase 6** | Visualization & Report | Complete | 5 charts (`charts/01_*.png` – `05_*.png`) & `N6_Bike_Sharing_Report.pdf` |

---

## 2. Cross-Engine Consistency Check

- **Raw input records:** MapReduce (`6,672,881`) = Pig (`6,672,881`) = Hive `quality.tsv` (`410 + 1,887,908 + 2,121,506 + 2,663,057 = 6,672,881`).
- **Valid records:** MapReduce `Accepted` (`6,670,759`) = Hive `quality.tsv` (`6,670,759`) = Hive `rider_summary.tsv` (`5,787,109 member + 883,650 casual = 6,670,759`).

---

## 3. Key Analytical Findings

- **Rider Split & Duration:**
  - `member`: **5,787,109** trips (avg **10.63 min**)
  - `casual`: **883,650** trips (avg **18.52 min**)
- **Weekday Commute Peaks:**
  - Morning peak (Hour `8`): **423,888** trips (`396,149` member / `27,739` casual)
  - Evening peak (Hour `17`): **493,197** trips (`440,637` member / `52,560` casual)
- **Top Start Station:** `6140.05` — **W 21 St & 6 Ave** (`28,923` trips)
- **Top Route (Pig):** **Central Park S & 6 Ave -> Central Park S & 6 Ave** (`1,891` trips)

---

## 4. Presentation Files

- **Full PDF Report:** `N6_Bike_Sharing/N6_Bike_Sharing_Report.pdf`
- **Charts:**
  - `N6_Bike_Sharing/charts/01_top_stations.png`
  - `N6_Bike_Sharing/charts/02_weekday_demand.png`
  - `N6_Bike_Sharing/charts/03_ride_duration.png`
  - `N6_Bike_Sharing/charts/04_station_flows.png`
  - `N6_Bike_Sharing/charts/05_rider_types.png`
