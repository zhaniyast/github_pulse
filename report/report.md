---
title: "GitHub Pulse: Telling Real Open-Source Growth from Hype on GH Archive"
subtitle: "CSS 439 Distributed Big Data Systems — Final Project Report"
author: "Zhaniya, Ayazhan, Zhanibek"
date: "November 2026"
---

## Abstract

Stars are the usual way to judge an open-source project. They are also easy to inflate: a viral post can bring thousands of stars in a few days, after which the project goes quiet. We built an end-to-end distributed pipeline (HDFS → Spark → Apache Iceberg → AI → evaluation) on public GH Archive data for July–September 2026. It separates repositories whose attention lasts ("sustained") from repositories whose attention collapses ("hype"). The pipeline processed 22.3 million raw events (18.0 million after cleaning) and built daily activity for 2.77 million repositories. It labelled 51 repositories with a clear attention spike: 33 hype, 15 sustained and 3 mixed. A manual check of the 20 most prominent labels agreed with 14 of them, and every "sustained" label held up. An AI component embedded 11,404 issue titles with a sentence-transformer inside Spark, grouped them into 12 topics and supports semantic search. On 30 days of data the processing job runs 1.73× faster on 4 cores than on 1. During the project we also found a data-quality problem in the 2026 archive and corrected for it.

## 1. Introduction

The question behind the project is simple: **when a repository suddenly gets attention, is it the start of real adoption or just a spike?** Real adoption leaves traces beyond stars. Other people fork the code, open issues and pull requests, and keep contributing week after week. Hype leaves a spike of stars followed by silence.

Answering this needs the full public activity stream of GitHub, not a curated list. That stream is large, nested and arrives as many small files. It is a natural fit for distributed storage and processing. The project requirements were:

- store raw data in HDFS;
- process it with Spark;
- manage tables with Apache Iceberg, using at least two of its features;
- add an AI component;
- evaluate both the results and the system itself.

## 2. Data and ingestion

**Source.** [GH Archive](https://www.gharchive.org/) publishes one gzipped JSON file per hour with every public GitHub event since 2011. No API key is needed.

**Sampling.** We used July 1 – September 30, 2026 (92 days) and two fixed hours per day, 00:00 and 12:00 UTC. That gives 184 hourly files; two more hourly files from an early test also reached HDFS (186 in total) but are not used by the pipeline. The full quarter would be about 50 GB. At our measured download speed of 0.29 MB/s per stream, it would have taken more than a day to download, and it would not fit on the laptop disk (21 GB free). Two fixed hours keep every calendar day, which the labelling rule needs because it follows each repository for 30 days after its spike. All comparisons are between repositories inside the same sample, so the sampling lowers absolute counts but treats every repository the same way.

**Ingestion into HDFS** (`ingest/download.py`). Each file is downloaded and written to HDFS through the WebHDFS REST API at `/gharchive/raw/date=YYYY-MM-DD/HH.json.gz`. The `date=` folders let Spark prune by date later. Each write is atomic: data goes to a temporary `._loading` file that is then renamed, so an interrupted run never leaves a half-written file. Hours that are already in HDFS are skipped, so the script can simply be re-run after a failure. Network errors are retried with back-off, every file is checked as valid gzip, and every attempt is logged (status, bytes, timings). The log is loaded into the Iceberg table `gh.ingest_log` (`ingest/register_log.py`).

| Ingestion metric | Value |
| --- | --- |
| Files loaded | 186 (4.01 GB compressed) |
| Raw events | 22,314,404 |
| Download speed | 0.29 MB/s per stream (the bottleneck) |
| Write speed into HDFS | 97 MB/s |

**Privacy.** GitHub logins are personal data, so they are never stored. During processing each login is replaced by a salted SHA-256 hash (`actor_hash`). The hash is enough to count distinct contributors but cannot be reversed into a login. Bot accounts (logins ending in `[bot]`) are removed. On a two-day test sample they made up 16.5% of events.

## 3. System architecture

![End-to-end pipeline. Every stage is a separate script that reads the previous stage's output from HDFS or Iceberg, so each stage can be re-run on its own.](figures/00_pipeline.png){width=70%}

The whole system runs in Docker Compose on one laptop:

- an HDFS NameNode and two DataNodes (replication factor 1);
- a Spark 3.5 standalone master with two workers (2 cores and 2 GB each);
- a JupyterLab container for analysis.

One custom Spark image contains the Iceberg 1.10 runtime, the Python libraries and the pre-downloaded MiniLM model, so every worker can run the AI step without internet access. Spark is configured with an Iceberg catalog `lake` whose warehouse is `hdfs://namenode:9000/warehouse`.

**Where distribution matters.**

- *Storage:* HDFS splits files into blocks across both DataNodes.
- *Processing:* Spark reads the hourly files in parallel, one task per file. Deduplication and the per-repository aggregations are shuffled across both workers.
- *AI:* embeddings are computed inside Spark executors, so the model runs on all cores at once.

Pandas is used only for small aggregated results in the plotting notebook.

## 4. Processing and storage with Iceberg

The main Spark job, `jobs/process_events.py`, runs in five steps:

1. **Read** the raw JSON with an explicit schema, which avoids a slow schema-inference pass. Only the needed fields are read, and the hour is taken from the file name.
2. **Clean** the events:
    - keep 7 event types (star, fork, push, pull request, issue, issue comment, release);
    - drop bots;
    - hash logins;
    - remove duplicate events by event id.
3. **Write** the clean events to `gh.events`, partitioned by `days(created_at)`.
4. **Aggregate** one row per repository per day into `gh.repo_daily`: stars, forks, pushes, opened PRs and issues, comments, releases and distinct contributors.
5. **Record** run metrics (time, events, cores).

After a 2-day test run, we ran the job in two batches. July took 120 s for 8.5 M events, and August–September took 158 s for 9.5 M events. The result is 18,014,260 events in `gh.events` and 4,419,207 rows for 2,766,962 repositories in `gh.repo_daily`.

We used five Iceberg data-management features. All of them are shown live in `notebooks/iceberg_features.ipynb`.

| Feature | How it is used | Measured effect |
| --- | --- | --- |
| Snapshots and time travel | Each batch commits a new snapshot of `gh.events` | `VERSION AS OF` the first snapshot (a 2-day test load) returns 465,226 events; the current one returns 18,014,260 |
| Hidden partitioning | `gh.events` is partitioned by `days(created_at)`; queries filter on the timestamp only | One day is read in 0.28 s vs 1.14 s for the full table |
| Idempotent writes and `MERGE INTO` | Events use `overwritePartitions()`; `gh.repo_daily` is upserted with `MERGE INTO` | Re-running a batch replaces its days instead of duplicating them; the demo updated one row and inserted another in a single statement |
| Schema evolution | A `topic_cluster` column is added to `gh.repo_daily` | No data files were rewritten (3 files before and after) |
| Table maintenance | `rewrite_data_files` compacts small files; `expire_snapshots` removes old versions | Demonstrated in the notebook |

Storage also became much more efficient. The same events take **0.54 GB in Iceberg (Parquet + zstd) against 3.97 GB of raw JSON.gz, 7.3× less**, because only the needed columns are kept and columnar compression works well on repetitive fields.


## 5. Growth vs hype

### 5.1 A data-quality problem in the 2026 archive

Our first rule took the day with the most stars as the spike. It produced spikes that clustered on the same few dates. Looking at weekly volumes explained why. About 96% of 2026 events are `PushEvent`. All the other types (stars, forks, issues, pull requests, comments) rise and fall **together**, by up to about 40× between late August and mid-September, while pushes do not. This is a change in how the archive captured events, not a change in user behaviour. Any rule based on raw star counts would mostly detect these capture jumps.

![Weekly event volume by group, each indexed to its own average week (log scale). All non-push types move together, which points to a capture artefact.](figures/02b_capture_by_week.png){width=64%}

**Fix.** We define *attention* as stars + forks and divide it by the total attention of all repositories on the same day (per million). A repository's **share** of the day's attention does not depend on how many events the archive happened to capture that day.

### 5.2 Labelling rule

The rule is implemented in `jobs/label_repos.py`, and all thresholds are parameters.

1. For each repository, the **spike day** is the day with the highest attention share. It must be followed by 30 days of data and have at least 8 stars + forks in the spike week.
2. **retention** = attention share in days 7–30 after the spike ÷ attention share in the spike week.
3. **active_days_after** = number of days in 7–30 with at least one contributor (push, PR, issue or comment).
4. The labels:
    - **hype**: retention < 0.25 **and** active_days_after < 5;
    - **sustained**: retention ≥ 0.5 **or** active_days_after ≥ 10;
    - **mixed**: everything else.

The rule labelled 51 repositories: **33 hype (65%), 15 sustained (29%) and 3 mixed (6%)**. Most attention spikes do not last.

![Each labelled repository by retention and contributor activity; dashed lines are the thresholds.](figures/04_labels_scatter.png){width=66%}


## 6. AI component

**Goal.** Understand *what* the active and trending projects are about, and let a user search their issues by meaning rather than by keyword.

**Method** (`ai/embed_cluster.py`):

1. **Select repositories.** We take the 2,000 most active repositories (by opened PRs and issues) plus all labelled ones, and collect titles of newly opened issues and PRs. Titles are at least 10 characters long, deduplicated, and capped at 200 per repository. This gives 11,404 titles, and all of them turned out to be issue titles: the pull-request events in our 2026 data carry no title in the field we extract, so no PR title passed the filter. The AI component therefore covers issues only.
2. **Embed the titles.** Each title is turned into a 384-dimensional vector by the sentence-transformer **all-MiniLM-L6-v2**. The model runs inside a Spark pandas UDF: it is loaded once per executor process, and the work is split into 16 partitions across both workers.
3. **Cluster.** **MLlib KMeans** with cosine distance groups the vectors. k is chosen from {6, 8, 10, 12} by the silhouette score.
4. **Search** (`ai/search.py`). The query is encoded with the same model, and Spark scores it against every stored vector with a dot product (`zip_with` + `aggregate`). Because the vectors are normalised, this is cosine similarity.

**Results.**

- **Speed.** Embedding ran at **106 titles/s on 4 cores**: 107 s for 11,404 titles, 137 s for the whole job.
- **Topics.** The best k was **12**, with a silhouette of **0.048**. This is low: short titles overlap heavily, so the clusters are fuzzy. They are still readable. Examples include bugs and errors; AI agents, APIs and security; code review and audit; plugins and settings; a Spanish-language cluster; and a cluster of auto-generated issues.
- **Search.** A query returns related titles even when they share no words with it. An English query also matched relevant Korean and German titles. One query takes about 8 s on the cluster.

![Size and top words of the 12 topic clusters.](figures/06_topic_clusters.png){width=62%}

## 7. Evaluation

### 7.1 Are the labels right? A manual check of 20 repositories

We checked the 20 labelled repositories with the largest spikes against public evidence available in November 2026: star counts reported by trend trackers and articles, releases, and project history. We could not open GitHub pages directly from our environment, so repositories with no public trace at all were judged by that absence, which makes those verdicts low-confidence. The full table is in `report/manual_review.csv`.

| Label | Checked | Agree | Partly | Disagree |
| --- | --- | --- | --- | --- |
| sustained | 6 | 6 | 0 | 0 |
| hype | 11 | 7 | 2 | 2 |
| mixed | 3 | 1 | 1 | 1 |
| **Total** | **20** | **14 (70%)** | **3 (15%)** | **3 (15%)** |

**What works.**

- All 6 sustained labels are correct. For example, `mattpocock/skills`, `MadsLorentzen/ai-job-search`, `debpalash/VoiceStudio` and `miuuyy/codex-chatgpt-web` kept growing and releasing for months.
- Among the hype labels, four unrelated, obscure repositories spiked within the same two days (July 3–4). They had no later activity and no trace on the web. Our rule cannot prove it, but this pattern is consistent with coordinated star campaigns.

**Where the rule fails.**

1. **Very large launches.** `deepseek-ai/deepseek-harness` is labelled hype, yet it went on to more than 200,000 stars and an active plugin ecosystem. Its launch week took such a large share of all attention that any later level looks like a collapse in relative terms.
2. **Old, established repositories.** `1c7/chinese-independent-developer` has existed since 2017. A short spike inside our window is not a launch, so "hype" is the wrong reading.
3. **Steady corporate projects.** Meta's `facebook/astryx` kept growing but was labelled mixed.

The fixes are clear future work: only consider repositories created shortly before their spike, and compare retention to the spike's size instead of using one fixed ratio.

### 7.2 Scalability

We ran the same job (read + clean + aggregate) with `spark.cores.max` set to 1, 2 and 4, on 7 and 30 days of data, with nothing else running on the cluster.

| Days | Events | 1 core | 2 cores | 4 cores | Speed-up (4 cores) | Efficiency |
| --- | --- | --- | --- | --- | --- | --- |
| 7 | 1,704,800 | 27.4 s | 25.1 s | 25.8 s | 1.06× | 27% |
| 30 | 8,207,591 | 87.9 s | 63.0 s | 50.7 s | **1.73×** | 43% |

![Speed-up against the ideal linear line.](figures/08_scalability_speedup.png){width=56%}

**7 days: extra cores do not help.** Each run has a fixed cost of roughly 20 s: starting executors, listing files in HDFS and scheduling tasks. On 7 days that cost dominates. You can see it in the 1-core numbers: 4.8× more data takes only 3.2× more time.

**30 days: the work is large enough to parallelise.** The speed-up is 1.39× on 2 cores and 1.73× on 4. It stays below linear for three reasons:

- all "nodes" share one laptop's CPU, memory and disk;
- gzip files cannot be split, so each file is read by a single task;
- the aggregation adds a shuffle.

Throughput on one core also rises with data size (62k → 93k events/s) as the fixed cost is spread over more events.

**Conclusion.** Distributed processing pays off once the data is large enough. On a real multi-machine cluster with separate disks, the efficiency would be higher.

## 8. Limitations

- **Sampling 2 of 24 hours** under-counts small repositories. Labels are reliable only for repositories with a clear spike, and 51 labelled repositories is a small set. The thresholds were set by inspecting distributions, not learned from labelled data.
- **The archive's uneven capture** is corrected by using attention shares, but absolute volumes across 2026 should not be compared directly.
- **One laptop** limits the scalability result. HDFS replication is 1 because both DataNodes share one physical disk, so a second copy would add no fault tolerance.
- **Low silhouette (0.048)**: topic boundaries are fuzzy, and cluster names built from frequent words can be generic.
- **The manual check** relies on public web evidence rather than direct inspection of every repository page.

## 9. Conclusion

We built and ran a complete distributed pipeline on real, open data. HDFS stores 4 GB of raw events. Spark cleans 22.3 M events and builds daily activity for 2.8 M repositories. Iceberg keeps the tables versioned, partitioned and upsertable, and stores them 7.3× more compactly than the raw data. A sentence-transformer running inside Spark adds topics and semantic search. The growth-vs-hype rule labels sustained projects reliably (6 of 6 confirmed) and flags suspicious one-day spikes. It misreads very large launches and old repositories. The most useful lesson came from the data itself: a naive star count would have measured changes in the archive, not changes in user behaviour, and checking the data before trusting it changed the method.

## Team contributions

| Member | Responsibility |
| --- | --- |
| Zhaniya | Cluster infrastructure (Docker, HDFS, Spark image), data ingestion into HDFS, running the full pipeline |
| Ayazhan | Spark processing, Iceberg tables and features, scalability experiment |
| Zhanibek | Growth-vs-hype labelling, AI component (embeddings, clustering, search), evaluation and manual review |

## Use of AI tools

In line with the course policy, we disclose that we used an AI assistant (Claude, Anthropic). It helped draft and debug parts of the pipeline code and configuration, and it helped draft this report from our results. All runs, measurements and figures come from our own execution of the pipeline on our cluster. The team reviewed and edited the text and is responsible for its content.

## References

1. GH Archive. https://www.gharchive.org/
2. Apache Iceberg documentation: Spark procedures, partitioning, time travel. https://iceberg.apache.org/docs/latest/
3. Apache Spark 3.5 documentation: Structured APIs, MLlib KMeans, pandas UDFs. https://spark.apache.org/docs/3.5.0/
4. Reimers, N. and Gurevych, I. (2019). Sentence-BERT: Sentence Embeddings using Siamese BERT-Networks. EMNLP. Model card for all-MiniLM-L6-v2: https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2
5. Project repository: https://github.com/zhaniyast/github_pulse
