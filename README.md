# GitHub Pulse

**An end-to-end distributed pipeline that tells real open-source growth from short-lived hype.**

CSS 439 Distributed Big Data Systems · Team project · Fall 2026
Team: Zhaniya (ingestion, HDFS, infrastructure) · Ayazhan (Spark processing, Iceberg, experiments) · Zhanibek (AI component, evaluation)

---

## The question

Stars are the usual way to judge an open-source project, but they are easy to inflate: one viral post can bring thousands of stars in a few days, and then the project is abandoned. Real adoption leaves other traces — forks, issues, pull requests and commits from many different people, week after week.

GitHub Pulse processes the public history of GitHub activity, finds repositories with a spike of stars and labels each one as **sustained growth** or **hype** based on what happens in the 30 days after the spike. An AI component groups the issues of active and trending projects into topics and offers semantic search over them.

## Pipeline

```mermaid
flowchart LR
    A[GH Archive<br/>hourly .json.gz] -->|ingest/download.py| B[(HDFS<br/>raw zone)]
    B -->|jobs/process_events.py<br/>Spark| C[(Iceberg<br/>gh.events<br/>gh.repo_daily)]
    C -->|jobs/label_repos.py| D[(gh.repo_labels)]
    C -->|ai/embed_cluster.py<br/>MiniLM + k-means| E[(gh.title_embeddings<br/>gh.topic_clusters)]
    D --> F[Analysis notebooks<br/>& semantic search]
    E --> F
```

| Stage | Script | Output |
| --- | --- | --- |
| Ingestion | `ingest/download.py` | Raw hourly files in HDFS: `/gharchive/raw/date=YYYY-MM-DD/HH.json.gz` |
| Ingestion log | `ingest/register_log.py` | `gh.ingest_log` |
| Spark processing | `jobs/process_events.py` | `gh.events` (cleaned events), `gh.repo_daily` (repo × day metrics) |
| Labelling | `jobs/label_repos.py` | `gh.repo_labels` (sustained / hype / mixed) |
| AI component | `ai/embed_cluster.py` | `gh.title_embeddings`, `gh.topic_clusters`, `gh.repo_topics` |
| Semantic search | `ai/search.py` | Top-k most similar issues for a free-text query |
| Iceberg features | `notebooks/iceberg_features.ipynb` | Demonstration of 5 data-management features |
| Scalability experiment | `jobs/benchmark.py` | `data/metrics/scalability.csv` |

## Where and why distributed computing is used

- **Storage — HDFS** (1 NameNode, 2 DataNodes). Raw data is stored as immutable hourly files; everything downstream can be rebuilt from it.
- **Processing — Spark** (1 master, 2 workers). Tens of millions of nested JSON events do not fit comfortably in a single pandas process. Spark reads files in parallel (one task per hourly file), and the deduplication and per-repository aggregations are shuffled across the workers.
- **Table management — Apache Iceberg** on HDFS. Snapshots, time travel, schema evolution, `MERGE INTO` and file compaction on top of plain Parquet files.
- **AI — inside Spark.** Embeddings are computed by a pandas UDF: each worker loads the model once and encodes its own partition of titles; similarity search and k-means also run on the cluster.

Pandas is used only on small, already aggregated results for plotting.

## Dataset

[GH Archive](https://www.gharchive.org/) records every public GitHub event and publishes one gzipped JSON file per hour since 2011. No API key is needed.

| | |
| --- | --- |
| Period | July 1 – September 30, 2026 (92 days) |
| Sampling | 2 hours per day (00:00 and 12:00 UTC) — 184 hourly files used by the pipeline |
| Size | 186 hourly files in HDFS (the 184 above + 2 from an early test, not used), 4.0 GB compressed, 22.3 million raw events (18.0 million after cleaning) |
| Event types used | `WatchEvent` (star), `ForkEvent`, `PushEvent`, `PullRequestEvent`, `IssuesEvent`, `IssueCommentEvent`, `ReleaseEvent` |

**Why sampling.** At the measured bandwidth (~0.3–0.5 MB/s per stream) the full quarter (~50 GB) would take more than a day to download and would not fit on the laptop disk. Two fixed hours per day keep every day of the quarter, which is required to observe 30 days after each spike, while reducing the volume twelve-fold. All metrics are compared between repositories within the same sample, so the sampling affects absolute counts but not the ranking.

## Data cleaning and privacy

- Only the 7 event types above are kept; duplicates are removed by event id.
- Bot accounts (logins ending in `[bot]`) are removed. On a two-day sample they produced **92,023 of 557,250 events (16.5%)**.
- **GitHub logins are never stored.** They are replaced by a salted SHA-256 hash (`actor_hash`): the analysis only needs to count distinct contributors, not to know who they are.

## Requirements

- Docker Desktop (Windows: WSL 2 backend; macOS on Apple Silicon: enable *Use Rosetta for x86_64/amd64 emulation* — HDFS images are amd64-only, Spark runs natively)
- 16 GB RAM recommended (8 GB works with reduced worker resources, see `infra/README.md`)
- ~15 GB free disk: ~6 GB for images, ~4 GB raw data, the rest for Iceberg tables and Spark temp files

## How to reproduce

All `docker compose` commands are run from the `infra` folder.

```bash
git clone https://github.com/zhaniyast/github_pulse.git
cd github_pulse/infra

# 1. Build the image (Spark 3.5.8 + Iceberg 1.10.0 + Python libs + MiniLM model) and start the cluster
docker compose build jupyter
docker compose up -d

# 2. Check that HDFS, Spark and Iceberg work together -> "CLUSTER IS READY"
docker compose exec spark-master spark-submit /workspace/jobs/smoke_test.py

# 3. Download the data into HDFS (re-runnable: already loaded hours are skipped)
docker compose exec spark-master python3 /workspace/ingest/download.py --start 2026-07-01 --days 92 --hours 0,12
docker compose exec spark-master spark-submit /workspace/ingest/register_log.py

# 4. Spark processing -> gh.events, gh.repo_daily
docker compose exec spark-master spark-submit /workspace/jobs/process_events.py --stats

# 5. Growth vs hype labels -> gh.repo_labels
docker compose exec spark-master spark-submit /workspace/jobs/label_repos.py --min-peak 8

# 6. AI component -> embeddings, topic clusters; then try semantic search
docker compose exec spark-master spark-submit /workspace/ai/embed_cluster.py
docker compose exec spark-master spark-submit /workspace/ai/search.py "memory leak when loading a model on GPU"

# 7. Scalability experiment (~10 min; run with nothing else on the cluster) -> data/metrics/scalability.csv
docker compose exec spark-master python3 /workspace/jobs/benchmark.py --days 7,30
```

Then open JupyterLab at http://localhost:8888 and run `notebooks/iceberg_features.ipynb` and the evaluation notebook.

Web UIs: HDFS http://localhost:9870 · Spark http://localhost:8080 · Jupyter http://localhost:8888

## Iceberg data-management features

| Feature | Where |
| --- | --- |
| Snapshots and time travel | Each processing run is a snapshot of `gh.events`; the notebook reads the first snapshot (a 2-day test load) and the current table |
| Hidden partitioning | `gh.events` is partitioned by `days(created_at)`; queries filter on the timestamp and read only the needed files |
| Schema evolution | A `topic_cluster` column is added to `gh.repo_daily` without rewriting data |
| `MERGE INTO` | `gh.repo_daily` is upserted on every run, so re-runs and late data never create duplicates |
| Table maintenance | `rewrite_data_files` compacts small files; `expire_snapshots` removes old versions |

## Labelling rule: sustained growth vs hype

**Attention** = stars + forks. In the 2026 GH Archive the capture of non-push events is uneven (all of them jump together by up to ~40× between late August and mid-September, see `02b_capture_by_week.png`), so raw counts are not comparable across days. Attention is therefore taken as a **share of the day's total attention** (per million), which cancels the capture artefact.

For every repository, the **spike day** is the day with the highest attention share (only spikes followed by 30 days of data and with at least 8 stars + forks in the spike week are considered). For the top 500 spikes:

- `retention` = attention share in days 7–30 after the spike / attention share in the spike week
- `active_days_after` = days in 7–30 with at least one contributor (push, PR, issue or comment)

| Label | Rule |
| --- | --- |
| hype | retention < 0.25 **and** active_days_after < 5 |
| sustained | retention ≥ 0.5 **or** active_days_after ≥ 10 |
| mixed | everything else |

Thresholds are parameters of `jobs/label_repos.py`. They are tuned on the distributions the script prints and checked by a manual review of the 20 largest spikes: 14 agree, 3 partly, 3 disagree (`report/manual_review.csv`).

## Results

All numbers come from one full run on a laptop (16 GB RAM, Docker Desktop, 2 Spark workers × 2 cores).

**Ingestion and processing**

| Stage | Result |
| --- | --- |
| Download → HDFS | 186 files, 4.01 GB, 22,314,404 events; ~0.3 MB/s per stream from GH Archive, 97 MB/s writes into HDFS |
| Spark processing | July: 8.5 M events in 120 s; Aug–Sep: 9.5 M events in 158 s |
| `gh.events` | 18,014,260 clean events (bots and duplicates removed), 3 snapshots |
| `gh.repo_daily` | 4,419,207 rows for 2,766,962 repositories |
| Storage | Iceberg (Parquet + zstd) 0.54 GB vs 3.97 GB raw JSON.gz — **7.3× smaller** |

**Data-quality finding.** About 96% of 2026 events are `PushEvent`. Stars, forks, issues and PRs are captured unevenly over time and move together, so a naive "most stars" rule finds artefacts rather than real spikes. Normalising by the daily share fixed this (see the labelling rule).

**Growth vs hype.** 51 repositories passed the spike filter: **33 hype, 15 sustained, 3 mixed**.
- Sustained examples: `mattpocock/skills`, `MadsLorentzen/ai-job-search`, `bilawalsidhu/gods-eye-view`, `debpalash/VoiceStudio`, `deeplethe/utopia`.
- Hype examples: `deepseek-ai/deepseek-harness`, `xai-org/grok-build`, plus four unrelated repositories that spiked within the same two days (July 3–4) with no later activity — a pattern consistent with coordinated star campaigns (checked manually in the report).

**AI component.** 11,404 issue titles (pull-request events in the 2026 data carried no title, so none were included) from the 2,000 most active repositories were embedded with all-MiniLM-L6-v2 inside a Spark pandas UDF (**106 titles/s on 4 cores**). KMeans (cosine) chose k = 12 by silhouette (0.048 — low, the topics overlap). Clusters include bugs/errors, AI agents/API/security, code review/audit, plugins/settings, a Spanish-language cluster and a cluster of auto-generated issues. Semantic search returns relevant titles across languages (e.g. Korean and German matches for an English query), ~8 s per query.

**Iceberg features in practice.** Time travel: 465,226 events in the first snapshot (a 2-day test load) vs 18,014,260 now. Partition pruning: one day reads in 0.28 s vs 1.14 s for the full table. Schema evolution added a column without rewriting files (3 → 3). `MERGE INTO` updated an existing row and inserted a new one in one statement.

**Scalability** (same job, `spark.cores.max` = 1 / 2 / 4, nothing else running on the cluster):

| Days | Events | 1 core | 2 cores | 4 cores | Speed-up (4 cores) | Efficiency |
| --- | --- | --- | --- | --- | --- | --- |
| 7 | 1,704,800 | 27.4 s | 25.1 s | 25.8 s | 1.06× | 27% |
| 30 | 8,207,591 | 87.9 s | 63.0 s | 50.7 s | **1.73×** | 43% |

On 7 days the job is dominated by fixed overhead (executor start-up, file listing, scheduling, ~20 s), so extra cores do not help. On 30 days the speed-up appears: 1.39× on 2 cores and 1.73× on 4. It stays below linear because all "nodes" share one laptop's CPU, memory and disk, and because each gzip file is read by a single task. Throughput also grows with data size (62 k → 93 k events/s on one core) as the fixed cost is amortised. Conclusion: distributed processing pays off only once the data is large enough.

Figures: `report/figures/01`–`09`.

## Limitations

- Sampling 2 of 24 hours per day undercounts activity of small repositories; labels are reliable only for repositories with a clear spike.
- All "nodes" run on one laptop: the cluster demonstrates distributed processing, but the speed-up is limited by the shared CPU, memory and disk.
- HDFS replication is set to 1: both DataNodes share one physical disk, so a second replica would add no fault tolerance.
- GitHub has changed event payloads over the years; only fields present in the chosen period are used.

## Repository structure

```
infra/          docker-compose.yml, hadoop.env, Spark image (Dockerfile, requirements, spark-defaults.conf)
ingest/         download.py (GH Archive -> HDFS), register_log.py (ingestion log -> Iceberg)
jobs/           smoke_test.py, process_events.py, label_repos.py, benchmark.py
ai/             embed_cluster.py (embeddings + k-means), search.py (semantic search)
notebooks/      iceberg_features.ipynb, evaluation notebook
report/         final report
data/           local logs and metrics (not in Git)
```

## Data source and licence

Event data: [GH Archive](https://www.gharchive.org/), public GitHub timeline. Embedding model: [sentence-transformers/all-MiniLM-L6-v2](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2) (Apache 2.0).
