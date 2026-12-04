# GitHub Pulse — Project Report

Dec 4, 2026 · Zhaniya, Ayazhan, Zhanibek

## Abstract

GitHub Pulse separates sustained growth from short-lived hype among GitHub repositories, using public GH Archive events. We built an end-to-end pipeline (GH Archive → HDFS → Spark → Apache Iceberg → AI layer) and ran it on a fully distributed cluster of three student laptops: 4 HDFS DataNodes and 3 Spark workers with 8 cores in total.

Over a 98-day analysis window (Jul 1 – Oct 6, 2026) the pipeline cleaned 22,955,674 raw events into 18,645,935 events and 4,752,764 repo-day rows in 613 s on 8 cores. It labelled 253 repositories with a star spike (137 hype, 92 sustained, 24 mixed) and grouped 11,880 issue and PR titles into 10 topics.

The cluster finished a job after losing a worker mid-run and restored HDFS replicas without data loss. On 30 days of data, going from 2 to 4 cores cut the job time by 1.22×; going to 8 cores gave nothing more, because remote executors read data over Wi-Fi. We also found that GH Archive itself became incomplete in 2026, and we restricted the analysis window accordingly.

## Introduction

Star counts are a poor signal of a project's health: a repository can gain thousands of stars in a day from a social-media post and then go quiet. Our question is whether activity after a star spike (pushes, pull requests, issues, contributors) tells real growth apart from hype.

The course asked for a pipeline that goes from an open data source through HDFS, Spark and Iceberg to an AI component, deployed on more than one machine. GH Archive fits: it is open, large, and arrives as hourly JSON files, which suits a distributed ingest and batch processing.

**Team:** Zhaniya (infrastructure, ingestion, HDFS, cluster operation), Ayazhan (Spark processing, Iceberg, benchmark), Zhanibek (AI component and evaluation).

## Data

We loaded 306 hourly GH Archive files (Jul 1 – Nov 30, 2026; about 4.6 GiB) and used only the 98 days up to Oct 6 for analysis. [GH Archive](https://www.gharchive.org/) publishes every public GitHub event as one gzipped JSON file per hour. To fit three laptops we sampled two hours a day, 00:00 and 12:00 UTC (05:00 and 17:00 in Almaty), so every number below is a 2-in-24 sample, not a full count.

| Period | Days | Files | Size | Used for |
| --- | --- | --- | --- | --- |
| Jul 1 – Sep 30, 2026 | 92 | 184 | ≈ 3.7 GB | trend analysis |
| Oct 1 – Oct 6, 2026 | 6 | 12 | ≈ 0.25 GB | trend analysis |
| Oct 7 – Nov 30, 2026 | 55 | 110 | ≈ 0.7 GB | data volume and benchmark only |

Every file is recorded in the ingest log (Iceberg table `gh.ingest_log`). All 306 files arrived. Two earlier test files (Jul 15, hours 01 and 02) are not part of the dataset. The Oct–Nov load moved 122 files (≈ 0.97 GB) at 4.3–4.5 MB/s.

### Data quality: GH Archive is incomplete in 2026

From Oct 7, push, create and delete events start to disappear from GH Archive, and from Oct 27 there are none at all. This is a gap in the source, not a drop in GitHub activity: other event types remain, at normal volumes.

![Events per day, Sep 20 – Nov 30, 2026](../docs/figures/events_per_day_drop_en.png)

| Event type | Oct 1, 12:00 UTC | Nov 10, 12:00 UTC |
| --- | --- | --- |
| PushEvent | 70,908 | 0 |
| CreateEvent | 11,872 | 0 |
| DeleteEvent | 3,348 | 0 |
| PullRequestEvent | 2,608 | 1,623 |
| IssuesEvent | 888 | 603 |
| IssueCommentEvent | 1,042 | 455 |
| PullRequestReviewEvent | 660 | 431 |
| WatchEvent (stars) | 356 | 272 |
| ReleaseEvent | 213 | 277 |

Others have reported the same: Google Open Source estimated GH Archive completeness at about 50% since 2025 ([blog, Sep 2026](https://opensource.googleblog.com/2026/09/how-much-should-you-trust-your-oss-data.html)), and [OSSInsight](https://ossinsight.io/data) marks event data after May 24, 2025 as incomplete. Even on a normal day, 356 stars in one hour for all of GitHub is far too few, so WatchEvent is undercounted throughout.

The analysis window also has gaps. Days that normally hold about 330 thousand events (two hours summed) dropped sharply:

| Days (2026) | Events per day | Normal |
| --- | --- | --- |
| Aug 19–21 | 22–57 thousand | ≈ 330 thousand |
| Aug 28–31 | 60–105 thousand | ≈ 330 thousand |
| Sep 2–3 | 3.7–4.7 thousand | ≈ 330 thousand |
| Sep 4–13 | 90–200 thousand (files 2–4× larger than usual) | ≈ 330 thousand |

**Decision:** we analyse Jul 1 – Oct 6 with all event types. Our growth metrics count contributors from PushEvent, so using the whole period without pushes was rejected. The August–September gaps are kept in the data and listed under Limitations.

Open question: why Sep 4–13 files are larger while holding fewer events (possibly lines that did not parse).

## Architecture

The cluster spans three laptops: storage and compute run on all three, while the HDFS NameNode and the Spark Master run only on the main laptop.

![Three-laptop cluster architecture](../docs/figures/architecture_3_laptops_en.png)

Everything runs in Docker, so all nodes use the same versions: Hadoop 3.2.1 (bde2020 images), Spark 3.5.8 and Apache Iceberg (image `github-pulse-spark:3.5.8`). In total the cluster has 4 DataNodes and 3 Spark workers with 8 cores and 8 GB of executor memory.

| Service | Where | Ports |
| --- | --- | --- |
| NameNode | Zhaniya | 9000 (RPC), 9870 (UI) |
| Spark Master | Zhaniya | 7077, 8080 (UI) |
| DataNode ×2 | Zhaniya | 9864–9867, 9874–9877 |
| DataNode | Ayazhan | 9884–9887 |
| DataNode | Zhanibek | 9894–9897 |
| Spark worker | each laptop | 7078, 8081 (UI), 7079–7085 |
| Spark driver | spark-master / jupyter | 7090–7091 / 7092–7093 |

**How nodes find each other.** Each container announces a host name (`namenode`, `datanode-zhanibek`, `spark-worker-ayazhan`). `extra_hosts` in the Compose files maps each name to a laptop IP taken from `.env`. HDFS clients and DataNodes connect by host name (`dfs.client.use.datanode.hostname`, `dfs.datanode.use.datanode.hostname`), so Docker-internal addresses never leak to other machines. Ports are published one-to-one and opened in the Windows firewall.

**Network lessons.** WSL2 had to run in mirrored networking mode with an inbound Hyper-V firewall rule. A home router with client isolation blocked all traffic between laptops; the cluster then ran over a phone hotspot. Changing networks only requires new IPs in `.env` and a restart; HDFS data survives.

Start-up and network steps are in [infra/MULTI_NODE.md](../infra/MULTI_NODE.md).

## Pipeline

Five scripts take raw hourly files to labelled repositories; each stage reads the previous stage's output from HDFS or Iceberg.

1. `ingest/download.py` downloads GH Archive files in parallel (3 workers) and writes them to HDFS through WebHDFS as `/gharchive/raw/date=YYYY-MM-DD/HH.json.gz`. The replication factor is set per file (`HDFS_REPLICATION`). A failed file is retried on the next run and an existing file is overwritten, so reruns never duplicate data.
2. `ingest/register_log.py` records each file (date, hour, size, event count, status) in the Iceberg table `gh.ingest_log`.
3. `jobs/process_events.py` (Spark) parses the JSON, keeps 7 event types, removes bot accounts and duplicate event IDs, and hashes user logins. It writes `gh.events` with `overwritePartitions` and aggregates per repository per day into `gh.repo_daily` with `MERGE INTO`.
4. `jobs/label_repos.py` finds star spikes and labels each spiked repository as hype, sustained or mixed (`gh.repo_labels`).
5. `ai/embed_cluster.py` embeds issue and PR titles, clusters them into topics and writes `gh.title_embeddings`, `gh.topic_clusters` and `gh.repo_topics`; `ai/search.py` runs semantic search over the embeddings.

### Processing results (Jul 1 – Oct 6)

| Step | Events |
| --- | --- |
| Raw events | 22,955,674 |
| Of the 7 kept types | 21,073,046 |
| Bot events removed | 2,425,543 |
| Duplicates removed | ≈ 1,568 |
| Final `gh.events` | 18,645,935 |

The events cover 2,949,241 repositories and produce 4,752,764 rows in `gh.repo_daily`. The job took 613 s on 8 cores.

### Iceberg tables

All tables live in the catalog `lake` (Hadoop catalog, warehouse `hdfs://namenode:9000/warehouse`, namespace `gh`).

| Table | Contents | Partitioning | Rows |
| --- | --- | --- | --- |
| `gh.events` | cleaned events, 7 types | by day of `created_at` | 18,645,935 |
| `gh.repo_daily` | per-repo daily metrics + `topic_cluster` | by month of `event_date` | 4,752,764 |
| `gh.repo_labels` | hype / sustained / mixed | — | 253 |
| `gh.title_embeddings` | 384-dim title vectors | — | 11,880 |
| `gh.topic_clusters` | topics and their top words | — | 10 |
| `gh.repo_topics` | topic of each repository | — | — |
| `gh.ingest_log` | ingest log | — | — |

**Fixes made during the run.** Executors ran out of memory (exit code 52) with 1 GB shared by 4 cores; every job now runs with `spark.executor.cores=1` and `spark.executor.memory=1g`. `MERGE INTO gh.repo_daily` failed after the AI step added the `topic_cluster` column, so the MERGE now lists its columns explicitly (commit `71dbbc4`).

## Fault tolerance and replication

The cluster lost a whole node in the middle of the main processing job and still finished it with no data lost. This was not a staged test: Docker on Ayazhan's laptop stopped when her disk filled up.

| What failed | What the system did | Evidence |
| --- | --- | --- |
| Spark worker on Ayazhan's laptop (disk full) | Spark logged `Lost executor` and `FetchFailed`, recomputed the lost shuffle output on the remaining 6 cores and finished the job | Spark UI with the worker DEAD and the job RUNNING; driver log |
| Executor on Zhanibek's laptop (out of memory, exit code 52) | Spark started a new executor and re-ran its tasks | driver log |
| DataNode on Ayazhan's laptop during writes | HDFS excluded the node (`Excluding datanode`) and wrote blocks to other DataNodes | NameNode log |
| Blocks stored on the lost DataNode | HDFS re-replicated them from the remaining copies | `fsck`: HEALTHY, 0 missing, 0 under-replicated blocks |
| Network drop while loading Nov 30, 00:00 | `ConnectionError` on `datanode-ayazhan`; the file was loaded again on the next run | `ingest_log` |

We also checked that data really lives on other machines: one test block had storage ID `DS-0109175f…` both in the NameNode's `fsck` output and in the logs of the DataNode on Zhanibek's Mac.

**Replication.** Both `/gharchive` and `/warehouse` use replication factor 2. We first tried 3, but Ayazhan's disk filled up; with 4 DataNodes, factor 2 survives the loss of any one DataNode. Spark writes new files with the HDFS default of 3, so after each job we run `hdfs dfs -setrep 2 /warehouse`.

**What does not survive.** The NameNode and the Spark Master run only on Zhaniya's laptop, so if it goes down the whole cluster stops, whatever the replication factor (see Limitations).

## Scalability

More cores helped only up to 4, and only when there was enough data. We ran `jobs/benchmark.py --cores 2,4,8 --days 7,30` on Dec 4, 2026 over home Wi-Fi; results are in `data/metrics/scalability.csv`.

![Benchmark: job time by cores and data size](../docs/figures/benchmark_cores_en.png)

- **7 days:** about 24 s at any core count. Most of the time is fixed overhead (starting executors, planning, writing Iceberg metadata), which extra cores cannot shorten.
- **30 days:** 2 → 4 cores is 1.22× faster (76.3 → 62.7 s); 4 → 8 cores gives nothing (62.0 s). The extra executors sit on other laptops and read their input and shuffle data over Wi-Fi. The real speed-up of 8 cores over 2 is 1.23×.
- **Throughput grows with data size:** about 72 thousand events/s on 7 days against about 132 thousand on 30 days, because the fixed overhead is spread over more data.

**One laptop against three.** An earlier run on Nov 29 on a single laptop processed 30 days on 4 cores in 50.7 s, faster than the 62.7 s on three laptops. At this data size the network costs more than the extra machines add. Distribution pays off when data no longer fits on one machine, not as a speed-up for 30 days of sampled data.

The benchmark depends on the network: a wired or more stable connection, and more days of data (for example 90), should move the break-even point.

## AI layer

Of 253 repositories with a star spike, 137 look like hype, 92 show sustained growth and 24 are mixed.

### Hype or growth: `label_repos.py`

A repository qualifies when its daily stars peak at 8 or more (`--min-peak 8`, in our 2-hour sample) before Sep 6, which leaves 30 days of follow-up before the end of the window. For each one we compare activity in the 30 days after the spike with activity before it: retention (post-spike pushes, PRs, issues and comments relative to the spike) and active days after the spike. Low retention means hype; high retention with continued activity means sustained growth.

| Label | Repositories |
| --- | --- |
| hype | 137 |
| sustained | 92 |
| mixed | 24 |

- **Plausible hype:** deepseek-ai/deepseek-harness (retention 0.19), xai-org/grok-build (0.237).
- **Sustained growth:** debpalash/VoiceStudio (retention 3.58, 5 active days after the spike), deeplethe/utopia, THU-MAIC/OpenMAIC, google/artemis.
- **Suspected star inflation:** several repositories with random-looking names (NairobiArthur/arsd, NicosiaAlice/Nec, Naturefluscreen/meccha-chameleon-vision) spiked on Jul 4 and had retention 0. They need a manual check.

Retention quantiles (10/25/50/75/90%) are 0, 0, 0.134, 0.919 and 2.192; active days after the spike are 0, 0, 0, 1 and 3. Half of the repositories, torvalds/linux included, show 0 active days after the spike only because we sample 2 hours a day. So the label rests mainly on retention.

### Topics: `embed_cluster.py`

We embedded 11,880 issue and PR titles from 2,000 repositories with [all-MiniLM-L6-v2](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2) (384 dimensions) as a distributed Spark job: about 101 titles/s on 8 cores, 219 s in total. K-means picked k = 10 by silhouette score, but the score is low (0.051; k = 6: 0.043, k = 8: 0.049, k = 12: 0.045), so the topics overlap heavily.

| Cluster | Titles | Repos | Top words |
| --- | --- | --- | --- |
| 1 | 1,997 | 662 | never, after, error, silently, run, every |
| 4 | 1,500 | 627 | audit, review, one, gate, state, agent |
| 3 | 1,292 | 495 | jpg, chapter, physical, convert, type, one |
| 0 | 1,269 | 498 | implement, data, task, features, model, agent |
| 9 | 1,209 | 195 | bank, auto, watchdog, e2e, connector, event |
| 8 | 1,208 | 564 | github, path, release, run, package, repo |
| 2 | 1,023 | 438 | api, agent, auth, client, implement, security |
| 7 | 954 | 156 | down, cli, week4, api, patch, mim |
| 5 | 750 | 301 | window, item, padding, destroy, page, text |
| 6 | 678 | 136 | por, para, que, web, frontend, les |

Cluster 6 groups titles by language (Spanish and French), not by topic. `ai/search.py` uses the same embeddings for semantic search over titles.

Open question: results of the manual check of 20 labelled repositories (Zhanibek).

## Iceberg features

Iceberg gave us safe reruns, incremental updates and a history of every table on plain HDFS, with no database server.

- **Partition overwrite.** `gh.events` is partitioned by day, and `process_events.py` writes it with `overwritePartitions`. Re-processing a date range replaces exactly those days and leaves the rest untouched.
- **MERGE INTO.** `gh.repo_daily` is updated with `MERGE INTO`: existing repo-days are updated, new ones inserted. Listing the columns explicitly lets the AI step add `topic_cluster` without breaking the merge.
- **Snapshots and time travel.** Every write creates a snapshot. `SELECT * FROM lake.gh.events.snapshots` lists them, and a query with `VERSION AS OF <snapshot_id>` or `TIMESTAMP AS OF '<time>'` reads the table as it was. `notebooks/iceberg_features.ipynb` demonstrates both.
- **Maintenance.** `CALL lake.system.expire_snapshots(..., retain_last => 2)` removed 96 data files, 8 manifests and 5 manifest lists from `gh.events` and 1 data file from `gh.repo_daily`. Two snapshots per table are kept for the time-travel demo. After clean-up `/warehouse` holds 1.4 GB.

Open question: paste the output of `SELECT * FROM lake.gh.events.snapshots` here (needs the cluster running).

## Limitations

- **Sampling.** We use 2 of 24 hours a day. Counts are a sample, short activity after a spike is often missed (0 active days even for torvalds/linux), and the labels rest mostly on retention.
- **Incomplete source.** GH Archive lost push, create and delete events after Oct 6 and has gaps inside the analysis window (Aug 19–21, Aug 28–31, Sep 2–13). The gaps hit all repositories on the same days, so the ranking between repositories suffers less than absolute counts, but growth metrics that span those days are distorted. Stars (WatchEvent) are undercounted throughout.
- **Single point of failure.** The NameNode and the Spark Master run only on Zhaniya's laptop. If it goes down, the cluster stops; HDFS high availability with a standby NameNode would remove this.
- **No rack awareness.** Two of the four DataNodes run on the same laptop, so both copies of a block can land there; losing that disk would lose those blocks for good. Putting `datanode1` and `datanode2` in one rack (`net.topology.script.file.name`) would make HDFS place the second copy on another machine. Running one DataNode per laptop is a simpler fix.
- **Network.** Wi-Fi is the bottleneck: 8 cores were no faster than 4, and three laptops were slower than one on 30 days. Some routers isolate clients, so the cluster needs a hotspot or a VPN such as Tailscale.
- **Weak topics.** Silhouette 0.051 means the 10 clusters overlap, and one cluster groups titles by language rather than topic.
- **Timing detail.** The processing log reports 221 s for both the events and the repo_daily stages; this looks like a measurement bug and should be checked before quoting per-stage times.

## Conclusion

1. A real distributed pipeline runs on three ordinary laptops: data is spread over 4 DataNodes on three machines, and Spark spreads work over 3 workers.
2. The cluster tolerates the loss of a worker node mid-job and restores replicas without data loss; the main laptop remains a single point of failure.
3. At our data size the network, not the CPU, limits speed: 4 cores is the sweet spot, and distribution pays off only for data that does not fit one machine.
4. Post-spike activity separates hype from growth for most spiked repositories (137 hype, 92 sustained), but sampling and gaps in GH Archive limit how far the labels can be trusted.

**Future work:** Tailscale for fixed addresses on any network; more hours per day and a longer window once GH Archive is complete again; rack awareness and a standby NameNode; repository descriptions and multilingual stop words for the topic model.

## Reproduction

Code: [github.com/zhaniyast/github_pulse](https://github.com/zhaniyast/github_pulse). Cluster setup is in `infra/MULTI_NODE.md`. Scripts run in this order: `download.py` → `register_log.py` → `process_events.py` → `label_repos.py --min-peak 8` → `embed_cluster.py` → `benchmark.py`. Every Spark job needs `--conf spark.executor.cores=1 --conf spark.executor.memory=1g`.

## Team contributions

| Member | Contribution |
| --- | --- |
| Zhaniya | cluster infrastructure (Docker, HDFS, networking across three laptops), ingestion, processing runs, data-quality analysis |
| Ayazhan | Spark processing and Iceberg sections, benchmark analysis, slides and demo |
| Zhanibek | AI component (labels, embeddings, clustering, search) and its evaluation |

## Use of AI

We used Claude (Anthropic) as an assistant: to debug the multi-laptop network and Docker setup, to diagnose the executor out-of-memory and MERGE errors, and to draft figures and parts of this report. Code changes made with it are marked `Co-Authored-By: Claude` in commit `71dbbc4`. All commands were run and all numbers were taken from our own logs and outputs; the team checked them.

## Sources

- [GH Archive](https://www.gharchive.org/)
- [Google Open Source Blog: How much should you trust your OSS data? (Sep 2026)](https://opensource.googleblog.com/2026/09/how-much-should-you-trust-your-oss-data.html)
- [OSSInsight dataset notes](https://ossinsight.io/data)
- [HDFS Architecture Guide (Hadoop 3.2.1)](https://hadoop.apache.org/docs/r3.2.1/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)
- [Spark Standalone Mode (3.5.8)](https://spark.apache.org/docs/3.5.8/spark-standalone.html)
- [Spark Configuration (3.5.8)](https://spark.apache.org/docs/3.5.8/configuration.html)
- [Apache Iceberg: Spark Writes](https://iceberg.apache.org/docs/latest/spark-writes/)
- [Apache Iceberg: Spark Queries](https://iceberg.apache.org/docs/latest/spark-queries/)
- [Apache Iceberg: Maintenance](https://iceberg.apache.org/docs/latest/maintenance/)
- [all-MiniLM-L6-v2 on Hugging Face](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2)
