"""
GitHub Pulse — загрузка GH Archive в HDFS (шаг 5 плана).

Качает часовые файлы https://data.gharchive.org/YYYY-MM-DD-H.json.gz и кладёт их в HDFS:
    /gharchive/raw/date=YYYY-MM-DD/HH.json.gz

Что делает скрипт:
  * пишет в HDFS через WebHDFS — на диске ноутбука файлы не копятся;
  * сначала пишет во временный файл, потом атомарно переименовывает —
    оборванная загрузка никогда не выглядит как готовый файл;
  * пропускает уже загруженные часы — можно спокойно перезапускать;
  * повторяет попытку при обрыве сети;
  * проверяет, что gzip целый, и считает события в каждом файле;
  * ведёт журнал data/ingest_log.csv и в конце печатает замеры и прогноз объёма.

Запуск (из папки infra):
    docker compose exec spark-master python3 /workspace/ingest/download.py --start 2026-07-15
    docker compose exec spark-master python3 /workspace/ingest/download.py --start 2026-07-01 --days 7 --workers 3

Основной объём проекта (квартал, 2 часа в сутки — ограничение по скорости сети и диску):
    docker compose exec spark-master python3 /workspace/ingest/download.py --start 2026-07-01 --days 92 --hours 0,12
"""
import argparse
import csv
import gzip
import io
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta

import requests

GHARCHIVE_URL = "https://data.gharchive.org/{day}-{hour}.json.gz"
WEBHDFS = "http://namenode:9870/webhdfs/v1"
HDFS_USER = "root"
RAW_ROOT = "/gharchive/raw"
LOG_PATH = "/workspace/data/ingest_log.csv"
LOG_FIELDS = ["day", "hour", "hdfs_path", "status", "bytes", "events",
              "download_s", "upload_s", "finished_at", "error"]

_log_lock = threading.Lock()
_print_lock = threading.Lock()


def say(msg):
    with _print_lock:
        print(msg, flush=True)


# ---------------------------------------------------------------- пути

def hdfs_path(day: date, hour: int) -> str:
    return f"{RAW_ROOT}/date={day.isoformat()}/{hour:02d}.json.gz"


def source_url(day: date, hour: int) -> str:
    return GHARCHIVE_URL.format(day=day.isoformat(), hour=hour)  # у GH Archive час без ведущего нуля


# ---------------------------------------------------------------- WebHDFS

def _webhdfs(path, op, method="GET", **params):
    params.update(op=op, **{"user.name": HDFS_USER})
    return requests.request(method, f"{WEBHDFS}{path}", params=params,
                            allow_redirects=False, timeout=60)


def hdfs_exists(path: str) -> bool:
    r = _webhdfs(path, "GETFILESTATUS")
    if r.status_code == 404:
        return False
    r.raise_for_status()
    return True


def hdfs_mkdirs(path: str):
    _webhdfs(path, "MKDIRS", "PUT").raise_for_status()


def hdfs_put_atomic(path: str, data: bytes):
    """Записать файл в HDFS: сначала во временный, потом переименовать."""
    tmp = f"{path}._loading"
    # Шаг 1: NameNode отвечает редиректом на DataNode, куда слать байты
    r = _webhdfs(tmp, "CREATE", "PUT", overwrite="true", replication=os.environ.get("HDFS_REPLICATION", "3"))
    if r.status_code != 307:
        raise RuntimeError(f"WebHDFS CREATE: expected 307, got {r.status_code}: {r.text[:200]}")
    # Шаг 2: отправляем данные на DataNode
    up = requests.put(r.headers["Location"], data=data, timeout=300)
    if up.status_code != 201:
        raise RuntimeError(f"WebHDFS upload: expected 201, got {up.status_code}: {up.text[:200]}")
    # Шаг 3: атомарное переименование в итоговое имя
    rn = _webhdfs(tmp, "RENAME", "PUT", destination=path)
    rn.raise_for_status()
    if not rn.json().get("boolean"):
        raise RuntimeError(f"WebHDFS RENAME failed for {path}")


# ---------------------------------------------------------------- скачивание

def download(url: str, retries: int):
    """Вернуть байты файла или None, если такого часа в архиве нет (404)."""
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, timeout=(15, 180))
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.content
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            if attempt == retries:
                raise
            wait = min(60, 5 * 2 ** (attempt - 1))
            say(f"   retry {attempt}/{retries - 1} in {wait}s ({type(e).__name__}): {url}")
            time.sleep(wait)


def count_events(data: bytes) -> int:
    """Распаковать на лету (по 1 МБ) и посчитать строки = события. Заодно проверка, что gzip целый."""
    n = 0
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as gz:
        while chunk := gz.read(1 << 20):
            n += chunk.count(b"\n")
    return n


# ---------------------------------------------------------------- один час

def load_hour(day: date, hour: int, retries: int) -> dict:
    path = hdfs_path(day, hour)
    row = dict(day=day.isoformat(), hour=hour, hdfs_path=path, status="", bytes=0, events=0,
               download_s=0.0, upload_s=0.0, error="")
    try:
        if hdfs_exists(path):
            row["status"] = "skipped"
            return row

        t0 = time.time()
        data = download(source_url(day, hour), retries)
        row["download_s"] = round(time.time() - t0, 2)
        if data is None:
            row["status"] = "missing"
            return row

        row["bytes"] = len(data)
        row["events"] = count_events(data)

        t1 = time.time()
        hdfs_put_atomic(path, data)
        row["upload_s"] = round(time.time() - t1, 2)
        row["status"] = "loaded"
    except Exception as e:  # noqa: BLE001 — один плохой час не должен ронять всю загрузку
        row["status"] = "failed"
        row["error"] = f"{type(e).__name__}: {e}"[:300]
    finally:
        row["finished_at"] = datetime.now().isoformat(timespec="seconds")
        write_log(row)
    return row


def write_log(row: dict):
    with _log_lock:
        os.makedirs(os.path.dirname(LOG_PATH), exist_ok=True)
        new = not os.path.exists(LOG_PATH)
        with open(LOG_PATH, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=LOG_FIELDS)
            if new:
                w.writeheader()
            w.writerow(row)


# ---------------------------------------------------------------- итоги

def summarize(rows, wall_s):
    loaded = [r for r in rows if r["status"] == "loaded"]
    by_status = {s: sum(r["status"] == s for r in rows) for s in ("loaded", "skipped", "missing", "failed")}
    say("\n" + "=" * 64)
    say("SUMMARY   " + "   ".join(f"{k}: {v}" for k, v in by_status.items()))
    if loaded:
        total_mb = sum(r["bytes"] for r in loaded) / 1e6
        events = sum(r["events"] for r in loaded)
        dl = sum(r["download_s"] for r in loaded)
        up = sum(r["upload_s"] for r in loaded)
        per_hour_mb = total_mb / len(loaded)
        per_hour_ev = events / len(loaded)
        say(f"Loaded:        {total_mb:,.1f} MB, {events:,} events in {len(loaded)} files")
        say(f"Per hour:      {per_hour_mb:,.1f} MB, {per_hour_ev:,.0f} events (average)")
        say(f"Wall time:     {wall_s:,.0f} s  ->  {total_mb / max(wall_s, 1e-9):,.2f} MB/s end-to-end")
        say(f"Download:      {total_mb / max(dl, 1e-9):,.2f} MB/s per stream")
        say(f"HDFS upload:   {total_mb / max(up, 1e-9):,.2f} MB/s per stream")
        say("\nProjection of raw size in HDFS (replication 1):")
        for label, days in (("1 day", 1), ("1 week", 7), ("1 month", 30), ("1 quarter", 92)):
            gb = per_hour_mb * 24 * days / 1000
            ev = per_hour_ev * 24 * days / 1e6
            say(f"   {label:<10} ~ {gb:7.1f} GB   ~ {ev:8.1f} M events")
    failed = [r for r in rows if r["status"] == "failed"]
    if failed:
        say("\nFailed hours (just run the same command again, loaded hours are skipped):")
        for r in failed:
            say(f"   {r['day']} {r['hour']:02d}h  {r['error']}")
    say(f"\nLog: {LOG_PATH}")
    say("=" * 64)


# ---------------------------------------------------------------- main

def parse_args():
    p = argparse.ArgumentParser(description="Load GH Archive hourly files into HDFS")
    p.add_argument("--start", required=True, type=date.fromisoformat, help="first day, YYYY-MM-DD")
    p.add_argument("--days", type=int, default=1, help="number of days (default 1)")
    p.add_argument("--hours", default="0-23",
                   help="hours per day: range 0-23, list 0,6,12,18 or both 0-2,12 (default 0-23)")
    p.add_argument("--workers", type=int, default=2, help="parallel downloads (default 2; slow internet -> 1)")
    p.add_argument("--retries", type=int, default=5, help="attempts per file (default 5)")
    return p.parse_args()


def parse_hours(spec: str) -> list:
    """'0-23' -> 0..23, '0,6,12,18' -> [0, 6, 12, 18], '0-2,12' -> [0, 1, 2, 12]."""
    hours = set()
    for part in spec.split(","):
        if "-" in part:
            a, b = (int(x) for x in part.split("-"))
            hours.update(range(a, b + 1))
        else:
            hours.add(int(part))
    if not hours or min(hours) < 0 or max(hours) > 23:
        raise SystemExit(f"--hours must be within 0-23, got: {spec}")
    return sorted(hours)


def main():
    args = parse_args()
    hours = parse_hours(args.hours)
    jobs = [(args.start + timedelta(days=d), h)
            for d in range(args.days) for h in hours]

    say(f"GH Archive -> HDFS: {len(jobs)} hourly files, {args.workers} parallel stream(s)")
    for day in sorted({d for d, _ in jobs}):
        hdfs_mkdirs(f"{RAW_ROOT}/date={day.isoformat()}")

    t0 = time.time()
    rows = []
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(load_hour, d, h, args.retries): (d, h) for d, h in jobs}
        for i, fut in enumerate(as_completed(futures), 1):
            r = fut.result()
            rows.append(r)
            size = f"{r['bytes'] / 1e6:6.1f} MB" if r["bytes"] else " " * 9
            events = f"{r['events']:>9,} events" if r["events"] else ""
            say(f"[{i:>4}/{len(jobs)}] {r['day']} {r['hour']:02d}h  {r['status']:<8} {size} {events}")

    summarize(rows, time.time() - t0)
    sys.exit(1 if any(r["status"] == "failed" for r in rows) else 0)


if __name__ == "__main__":
    main()
