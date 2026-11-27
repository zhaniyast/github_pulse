# GitHub Pulse

**An end-to-end distributed pipeline that tells real open-source growth from short-lived hype.**

CSS 439 Distributed Big Data Systems · Team project · Fall 2026
Team: Zhaniya (ingestion, HDFS, infrastructure) · Ayazhan (Spark processing, Iceberg, experiments) · Zhanibek (AI component, evaluation)

---

## The question

Stars are the usual way to judge an open-source project, but they are easy to inflate: one viral post can bring thousands of stars in a few days, and then the project is abandoned. Real adoption leaves other traces — forks, issues, pull requests and commits from many different people, week after week.

GitHub Pulse processes the public history of GitHub activity, finds repositories with a spike of stars and labels each one as **sustained growth** or **hype** based on what happens in the 30 days after the spike. An AI component groups the issues and pull requests of trending projects into topics and offers semantic search over them.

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
| Semantic search | `ai/search.py` | Top-k most similar issues/PRs for a free-text query |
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
| Sampling | 2 hours per day (00:00 and 12:00 UTC) — 184 hourly files |
| Size | ~22 MB and ~165,000 events per hourly file; ~4 GB and ~30 million events in total |
| Event types used | `WatchEvent` (star), `ForkEvent`, `PushEvent`, `PullRequestEvent`, `IssuesEvent`, `IssueCommentEvent`, `ReleaseEvent` |

**Why sampling.** At the available bandwidth (~0.5 MB/s) the full quarter (~50 GB) would take ~28 hours to download and would not fit on the laptop disk. Two fixed hours per day keep every day of the quarter, which is required to observe 30 days after each spike, while reducing the volume twelve-fold. All metrics are compared between repositories within the same sample, so the sampling affects absolute counts but not the ranking.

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
docker compose exec spark-master spark-submit /workspace/jobs/label_repos.py

# 6. AI component -> embeddings, topic clusters; then try semantic search
docker compose exec spark-master spark-submit /workspace/ai/embed_cluster.py
docker compose exec spark-master spark-submit /workspace/ai/search.py "memory leak when loading a model on GPU"

# 7. Scalability experiment (~1 hour) -> data/metrics/scalability.csv
docker compose exec spark-master python3 /workspace/jobs/benchmark.py
```

Then open JupyterLab at http://localhost:8888 and run `notebooks/iceberg_features.ipynb` and the evaluation notebook.

Web UIs: HDFS http://localhost:9870 · Spark http://localhost:8080 · Jupyter http://localhost:8888

## Iceberg data-management features

| Feature | Where |
| --- | --- |
| Snapshots and time travel | Each processing run is a snapshot of `gh.events`; the notebook compares the table after July and after the full quarter |
| Hidden partitioning | `gh.events` is partitioned by `days(created_at)`; queries filter on the timestamp and read only the needed files |
| Schema evolution | A `topic_cluster` column is added to `gh.repo_daily` without rewriting data |
| `MERGE INTO` | `gh.repo_daily` is upserted on every run, so re-runs and late data never create duplicates |
| Table maintenance | `rewrite_data_files` compacts small files; `expire_snapshots` removes old versions |

## Labelling rule: sustained growth vs hype

For every repository, the **spike day** is the day with the most stars (only spikes followed by 30 days of data are considered). For the top 500 spikes:

- `retention` = stars in days 7–30 after the spike / stars in the spike week
- `active_days_after` = days in 7–30 with at least one contributor (push, PR, issue or comment)

| Label | Rule |
| --- | --- |
| hype | retention < 0.25 **and** active_days_after < 5 |
| sustained | retention ≥ 0.5 **or** active_days_after ≥ 10 |
| mixed | everything else |

Thresholds are parameters of `jobs/label_repos.py`. They are tuned on the distributions the script prints and validated by a manual review of 20 repositories (see the report).

## Results

> To be filled in after the full run.

- Events processed, repositories, share of bots
- Distribution of labels and examples of sustained vs hype repositories
- Topic clusters of trending projects
- Scalability: speed-up from 1 to 4 cores on 7, 30 and 92 days of data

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
