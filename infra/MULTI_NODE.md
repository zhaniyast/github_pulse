# GitHub Pulse on three laptops (fully distributed mode)

The single-laptop setup (`docker-compose.yml`) is unchanged. This mode adds two files:

| Laptop | Runs | Compose files |
| --- | --- | --- |
| **Main** (Zhaniya) | NameNode, DataNode ×2, Spark master, Spark worker, Jupyter | `docker-compose.yml` + `docker-compose.main.yml` |
| **Ayazhan** | DataNode, Spark worker | `docker-compose.node.yml` |
| **Zhanibek** | DataNode, Spark worker (4 cores) | `docker-compose.node.yml` |

Result: 4 DataNodes on 3 machines, 3 Spark workers with 8 cores in total, HDFS replication 3.

## How it works

Containers on another laptop cannot be reached by their internal Docker IPs. So every service
announces a **name** (`namenode`, `datanode1`, `spark-worker-ayazhan`, …), and `extra_hosts`
in each compose file maps the names that live on *other* laptops to that laptop's IP. Every port
that other laptops use is fixed and published one-to-one:

| Service | Ports |
| --- | --- |
| NameNode | 9000 (RPC), 9870 (UI) |
| DataNode main-1 / main-2 / ayazhan / zhanibek | 9866-9864-9867 / 9876-9874-9877 / 9886-9884-9887 / 9896-9894-9897 |
| Spark master | 7077, 8080 (UI) |
| Spark worker (each laptop) | 7078, 8081 (UI), 7079–7085 (executor block managers) |
| Driver in `spark-master` / in `jupyter` | 7090–7091 / 7092–7093 |

Only one driver may run per container at a time (e.g. one `spark-submit` in `spark-master`).

## 1. Network (all three)

Either all laptops on **one Wi-Fi** that allows device-to-device traffic (a phone hotspot works;
university Wi-Fi usually does not), or install **Tailscale** (https://tailscale.com), sign in to one
shared tailnet and use the `100.x.y.z` addresses (`tailscale ip -4`). Write down the three IPs.

## 2. Firewall (Windows laptops, PowerShell as Administrator)

Main laptop:
```powershell
New-NetFirewallRule -DisplayName "GitHub Pulse" -Direction Inbound -Protocol TCP -Action Allow -LocalPort 9000,9864,9866,9867,9870,9874,9876,9877,7077,7078,"7079-7085","7090-7093",8080,8081
```
Ayazhan / Zhanibek (if Windows; macOS: allow Docker if the firewall is on):
```powershell
New-NetFirewallRule -DisplayName "GitHub Pulse" -Direction Inbound -Protocol TCP -Action Allow -LocalPort 9884,9886,9887,9894,9896,9897,7078,"7079-7085",8081
```

## 3. Code and image (Ayazhan, Zhanibek)

```bash
git clone https://github.com/zhaniyast/github_pulse.git
cd github_pulse/infra
```
Copy `.env.ayazhan.example` (or `.env.zhanibek.example`) to `.env` and fill in `MAIN_IP` and `PEER_IP`.
macOS: enable *Use Rosetta for x86_64/amd64 emulation* and give Docker at least 8 GB of memory.

## 4. Start

Main laptop (`git pull` first; copy `.env.main.example` to `.env`, fill in the two IPs):
```powershell
cd $HOME\github_pulse\infra
docker compose down          # stops containers; HDFS data is kept. NEVER add -v
docker compose -f docker-compose.yml -f docker-compose.main.yml up -d
```
Ayazhan and Zhanibek (the first run builds the image, 15–30 min):
```bash
docker compose -f docker-compose.node.yml up -d --build
```

## 5. Check

| Check | Expected |
| --- | --- |
| Main: `docker compose exec namenode hdfs dfsadmin -report` | `Live datanodes (4)`, names `datanode-ayazhan`, `datanode-zhanibek` |
| http://localhost:8080 on main | `Alive Workers: 3`, `Cores: 8 Total` |
| Main: `docker compose exec spark-master spark-submit /workspace/jobs/smoke_test.py` | `CLUSTER IS READY` |
| Main: `Test-NetConnection <IP> -Port 7078` for each other laptop | `TcpTestSucceeded : True` |

## 6. Spread the data

Existing blocks have one copy each. Make three copies (best on one Wi-Fi: about 9 GB is copied):
```powershell
docker compose exec namenode hdfs dfs -setrep -w 3 /warehouse /gharchive
docker compose exec namenode hdfs fsck / | Select-String "Under-replicated|Default replication|Average block replication"
```
Over the internet, replicate only the tables (`/warehouse`, ~0.5 GB) and leave `/gharchive` at 1–2.

## 7. Scalability experiment across machines

```powershell
docker compose exec spark-master python3 /workspace/jobs/benchmark.py --cores 2,4,8 --days 7,30
```
With `spark.executor.cores=1`, executors are spread over the workers, so 2 cores already run on two laptops.

## Back to single-laptop mode

```powershell
docker compose -f docker-compose.yml -f docker-compose.main.yml down
docker compose up -d
```
With replication 3 and only two remote DataNodes, every block keeps at least one copy on the main
laptop, so switching back loses no data. HDFS will report under-replicated blocks until you run
`hdfs dfs -setrep -w 1 /warehouse /gharchive`.

## Troubleshooting

| Symptom | Cause |
| --- | --- |
| Remote DataNode stuck at "waiting for namenode:9870" | `MAIN_IP` wrong, or main firewall blocks 9870/9000 |
| Worker not in the Spark UI | port 7077 blocked on main, or `MAIN_IP` wrong |
| Jobs hang with "Initial job has not accepted any resources" | other apps hold all cores, or executors cannot reach the driver (ports 7090–7093 on main) |
| Reads fail with "Connection refused" to `datanode-…` | that laptop's DataNode ports blocked, or wrong IP in `extra_hosts` |
