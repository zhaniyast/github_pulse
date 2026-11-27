# Кластер GitHub Pulse

HDFS (NameNode + 2 DataNode), Spark 3.5.8 (master + 2 worker), Iceberg 1.10.0 и JupyterLab в Docker.

## Что нужно

- **Docker Desktop** (на Windows — с WSL 2). В настройках Docker Desktop → Resources дать не меньше 6 ГБ памяти.
- Около **5 ГБ** свободного места под образы (без данных проекта).

## Первый запуск

Все команды — из папки `infra` репозитория:

```powershell
cd github_pulse\infra
docker compose up -d --build
```

Первый раз собирается образ Spark и скачиваются образы Hadoop — это 5–15 минут. Дальше запуск занимает секунды.

## Проверка

1. Открыть в браузере:
   - http://localhost:9870 — HDFS, вкладка **Datanodes**: должно быть **2** живых узла
   - http://localhost:8080 — Spark, должно быть **2** воркера (Alive Workers: 2)
   - http://localhost:8888 — JupyterLab с папками проекта
2. Запустить тест всего кластера:

```powershell
docker compose exec spark-master spark-submit /workspace/jobs/smoke_test.py
```

В конце должно появиться `CLUSTER IS READY: HDFS + Spark + Iceberg work together`.

## Каждый день

| Что | Команда |
| --- | --- |
| Запустить | `docker compose up -d` |
| Остановить (данные HDFS сохраняются) | `docker compose down` |
| Посмотреть, что запущено | `docker compose ps` |
| Логи сервиса | `docker compose logs -f spark-master` |
| Зайти внутрь контейнера | `docker compose exec spark-master bash` |
| Команды HDFS | `docker compose exec namenode hdfs dfs -ls /` |
| Удалить всё, включая данные HDFS | `docker compose down -v` |

## Spark в Jupyter

В ноутбуке достаточно:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("my-notebook").getOrCreate()
spark.sql("SHOW NAMESPACES").show()
```

Адрес кластера, HDFS и каталог Iceberg уже прописаны в `spark/spark-defaults.conf`. Таблицы называем `gh.<имя>`, например `gh.events`.

## Если ноутбук слабый

Создай рядом с `docker-compose.yml` файл `.env` (он не попадает в Git) и уменьши ресурсы воркеров:

```
WORKER_CORES=1
WORKER_MEMORY=1g
```

Потом `docker compose up -d`.

## Частые проблемы

- **В HDFS 0 DataNode** — подожди минуту после запуска: DataNode ждут NameNode. Если не помогло — `docker compose restart datanode1 datanode2`.
- **Порт занят** (8080, 8888, 9870) — закрой программу, которая его использует, или поменяй левую часть в `ports:` в `docker-compose.yml`.
- **Ошибки после `git pull` на Windows** — в репозитории есть `.gitattributes`, который держит конфиги в формате LF. Если клонировала до его появления, удали папку проекта и склонируй репозиторий заново (свои незакоммиченные файлы перед этим сохрани).
