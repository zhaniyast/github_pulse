# GitHub Pulse cluster

HDFS (1 NameNode + 2 DataNodes), Spark 3.5.8 (1 master + 2 workers), Iceberg 1.10.0 and JupyterLab in Docker.

## Requirements

- **Docker Desktop.** Windows: WSL 2 backend. macOS on Apple Silicon: enable *Settings → General → Use Rosetta for x86_64/amd64 emulation* (the HDFS images are amd64-only; Spark runs natively) and give Docker at least 8 GB of memory in *Settings → Resources*.
- About **6 GB** of free disk for the images (data not included).

## First start

Run all commands from the `infra` folder:

```bash
docker compose build jupyter
docker compose up -d
```

The first build takes 15–30 minutes (Spark image, Python libraries, PyTorch for CPU and the MiniLM model). Later starts take seconds.

## Check

1. Open in a browser:
   - http://localhost:9870 — HDFS, tab **Datanodes**: **2** nodes in service
   - http://localhost:8080 — Spark, **Alive Workers: 2**
   - http://localhost:8888 — JupyterLab with the project folders
2. Run the cluster test:

```bash
docker compose exec spark-master spark-submit /workspace/jobs/smoke_test.py
```

The output must end with `CLUSTER IS READY: HDFS + Spark + Iceberg work together`.

## Everyday commands

| Task | Command |
| --- | --- |
| Start | `docker compose up -d` |
| Stop (HDFS data is kept) | `docker compose down` |
| What is running | `docker compose ps` |
| Service logs | `docker compose logs -f spark-master` |
| Shell inside a container | `docker compose exec spark-master bash` |
| HDFS commands | `docker compose exec namenode hdfs dfs -ls /` |
| Delete everything including HDFS data | `docker compose down -v` |

## Spark in Jupyter

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("my-notebook").getOrCreate()
spark.sql("SHOW TABLES IN gh").show()
```

The cluster address, HDFS and the Iceberg catalog (`lake`, set as default) are configured in `spark/spark-defaults.conf`. Tables are named `gh.<name>`, e.g. `gh.events`.

## Smaller machines

Create a file `.env` next to `docker-compose.yml` (it is not committed) to reduce worker resources, then run `docker compose up -d`:

```
WORKER_CORES=1
WORKER_MEMORY=1g
```

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| `Read timed out` from pip during build | Slow connection. Run `docker compose build jupyter` again — finished layers are cached |
| HDFS shows 0 DataNodes | Wait a minute, then `docker compose restart datanode1 datanode2` |
| Port already in use (8080, 8888, 9870) | Close the program using it or change the left part of `ports:` in `docker-compose.yml` |
| `no matching manifest` on a Mac | Pull the latest version: `platform: linux/amd64` is set for the HDFS images |
| Config errors after cloning on Windows | `.gitattributes` keeps configs with LF line endings; re-clone if the repo was cloned before it was added |

## Three laptops

To run HDFS and Spark across three machines, see [MULTI_NODE.md](MULTI_NODE.md).
