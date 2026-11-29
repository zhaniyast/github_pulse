"""
GitHub Pulse — AI-компонент (шаги 15–16 плана): эмбеддинги заголовков и тематические кластеры.

Что делает (всё внутри Spark, распределённо по воркерам):
  1. Берёт топ --repos репозиториев по числу новых PR и issues плюс все размеченные в gh.repo_labels
     (в архиве 2026 года PR и issues редки, поэтому одних размеченных репозиториев мало для тем).
  2. Собирает заголовки их новых issues и pull requests из gh.events.
  3. Считает эмбеддинги моделью all-MiniLM-L6-v2 внутри pandas UDF: каждый воркер загружает модель
     один раз и обрабатывает свою часть заголовков пачками. Вектор — 384 числа, нормирован.
  4. Пишет gh.title_embeddings (Iceberg) — по ней работает семантический поиск (ai/search.py).
  5. Кластеризует векторы k-means из Spark MLlib, k выбирается по silhouette (косинусная мера).
  6. Подписывает кластеры частыми словами и пишет gh.topic_clusters и gh.repo_topics
     (тема репозитория = самый частый кластер его заголовков).

Запуск (из папки infra), после process_events.py и label_repos.py:
    docker compose exec spark-master spark-submit /workspace/ai/embed_cluster.py
"""
import argparse
import csv
import os
import time
from datetime import datetime

import pandas as pd
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.functions import array_to_vector
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import ArrayType, FloatType

MODEL = "sentence-transformers/all-MiniLM-L6-v2"   # уже лежит в образе (HF_HOME=/opt/models)
METRICS_PATH = "/workspace/data/metrics/ai_runs.csv"

STOPWORDS = set("""
a an the and or of to in on for with from by at as is are be was were it this that these those not no
add added adds adding update updated updates fix fixed fixes fixing use using support supports feat feature
chore docs doc bump build ci test tests refactor remove removed improve improved make new when how why what
issue bug pr into via do does dont don't can cannot should would will can't via vs v1 v2 v3 x
""".split())

_model = None  # своя копия модели в каждом Python-процессе воркера


@F.pandas_udf(ArrayType(FloatType()))
def embed(titles: pd.Series) -> pd.Series:
    global _model
    if _model is None:
        from sentence_transformers import SentenceTransformer
        _model = SentenceTransformer(MODEL, device="cpu")
    vecs = _model.encode(titles.tolist(), batch_size=64, normalize_embeddings=True,
                         show_progress_bar=False)
    return pd.Series([v.astype("float32").tolist() for v in vecs])


def parse_args():
    p = argparse.ArgumentParser(description="Titles of trending repos -> embeddings -> topic clusters")
    p.add_argument("--repos", type=int, default=2000, help="top repos by new PRs/issues (default 2000)")
    p.add_argument("--per-repo", type=int, default=200, help="max titles per repo (default 200)")
    p.add_argument("--k", default="6,8,10,12", help="k values to try for k-means (default 6,8,10,12)")
    p.add_argument("--partitions", type=int, default=16, help="partitions for embedding (default 16)")
    return p.parse_args()


def table_exists(spark, name):
    try:
        spark.table(name).limit(0).collect()
        return True
    except Exception:  # noqa: BLE001
        return False


def pick_repos(spark, n):
    """Топ-n репозиториев по числу новых PR и issues + все размеченные (рост/хайп) репозитории."""
    active = (spark.table("gh.repo_daily").groupBy("repo_id")
              .agg(F.sum(F.col("prs_opened") + F.col("issues_opened")).alias("opened"))
              .orderBy(F.desc("opened")).limit(n).select("repo_id"))
    if table_exists(spark, "gh.repo_labels"):
        labeled = spark.table("gh.repo_labels").select("repo_id", "label")
        repos = (active.join(labeled, "repo_id", "full")
                 .select("repo_id", "label").dropDuplicates(["repo_id"]))
        return repos, f"top {n} repos by new PRs/issues + labelled repos"
    return active.withColumn("label", F.lit(None).cast("string")), f"top {n} repos by new PRs/issues"


def save_metrics(row):
    os.makedirs(os.path.dirname(METRICS_PATH), exist_ok=True)
    new = not os.path.exists(METRICS_PATH)
    with open(METRICS_PATH, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)


def main():
    a = parse_args()
    spark = SparkSession.builder.appName("github-pulse-embed-cluster").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()

    # 1–2. Заголовки новых issues и PR у выбранных репозиториев (без повторов, не больше --per-repo на репо)
    repos, source = pick_repos(spark, a.repos)
    opened = (spark.table("gh.events")
              .filter(F.col("event_type").isin("IssuesEvent", "PullRequestEvent") &
                      (F.col("action") == "opened") & F.col("title").isNotNull() &
                      (F.length(F.trim("title")) >= 10))
              .join(F.broadcast(repos), "repo_id")
              .dropDuplicates(["repo_id", "title"]))
    w = Window.partitionBy("repo_id").orderBy(F.desc("created_at"))
    titles = (opened.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") <= a.per_repo)
              .select("event_id", "repo_id", "repo_name", "event_type", "created_at", "title", "label"))

    # 3–4. Эмбеддинги — распределённо, пачками внутри каждой партиции
    t = time.time()
    emb = titles.repartition(a.partitions).withColumn("embedding", embed(F.col("title")))
    emb.writeTo("gh.title_embeddings").using("iceberg").createOrReplace()
    n_titles = spark.table("gh.title_embeddings").count()
    t_embed = time.time() - t
    cores = spark.sparkContext.defaultParallelism
    print(f"[embed] {n_titles:,} titles from {source} in {t_embed:.0f}s "
          f"-> {n_titles / max(t_embed, 1e-9):,.0f} titles/s on {cores} cores", flush=True)

    # 5. k-means: перебираем k, берём лучший по silhouette (косинус — естественная мера для эмбеддингов)
    data = (spark.table("gh.title_embeddings")
            .withColumn("features", array_to_vector("embedding")).cache())
    evaluator = ClusteringEvaluator(featuresCol="features", distanceMeasure="cosine")
    best = None
    for k in [int(x) for x in a.k.split(",")]:
        model = KMeans(k=k, seed=42, featuresCol="features", distanceMeasure="cosine").fit(data)
        score = evaluator.evaluate(model.transform(data))
        print(f"[kmeans] k={k:<3} silhouette={score:.4f}", flush=True)
        if best is None or score > best[1]:
            best = (k, score, model)
    k, score, model = best
    clustered = model.transform(data).withColumnRenamed("prediction", "cluster").drop("features")

    # 6. Подписи кластеров: самые частые слова в заголовках кластера
    words = (clustered
             .select("cluster", F.explode(F.split(F.lower("title"), r"[^a-z0-9+#]+")).alias("w"))
             .filter((F.length("w") >= 3) & ~F.col("w").isin(list(STOPWORDS)) & ~F.col("w").rlike(r"^\d+$")))
    top_words = (words.groupBy("cluster", "w").count()
                 .withColumn("r", F.row_number().over(Window.partitionBy("cluster").orderBy(F.desc("count"))))
                 .filter("r <= 6").groupBy("cluster")
                 .agg(F.concat_ws(", ", F.collect_list("w")).alias("top_words")))
    sizes = clustered.groupBy("cluster").agg(F.count("*").alias("titles"),
                                            F.countDistinct("repo_id").alias("repos"))
    examples = (clustered.withColumn("r", F.row_number().over(
                    Window.partitionBy("cluster").orderBy(F.rand(42))))
                .filter("r <= 3").groupBy("cluster")
                .agg(F.concat_ws(" | ", F.collect_list("title")).alias("examples")))
    topics = sizes.join(top_words, "cluster").join(examples, "cluster").orderBy(F.desc("titles"))
    topics.writeTo("gh.topic_clusters").using("iceberg").createOrReplace()

    repo_topics = (clustered.groupBy("repo_id", "repo_name", "cluster").count()
                   .withColumn("r", F.row_number().over(Window.partitionBy("repo_id").orderBy(F.desc("count"))))
                   .filter("r = 1").select("repo_id", "repo_name", F.col("cluster").alias("topic_cluster"))
                   .join(top_words.withColumnRenamed("cluster", "topic_cluster"), "topic_cluster"))
    repo_topics.writeTo("gh.repo_topics").using("iceberg").createOrReplace()
    data.unpersist()

    total = time.time() - t0
    print("\n" + "=" * 64)
    print(f"Titles embedded: {n_titles:,}   best k = {k} (silhouette {score:.3f})   total {total:.0f}s")
    spark.table("gh.topic_clusters").select("cluster", "titles", "repos", "top_words").show(20, truncate=70)
    print("Tables: gh.title_embeddings, gh.topic_clusters, gh.repo_topics")
    print("=" * 64)

    save_metrics(dict(run_at=datetime.now().isoformat(timespec="seconds"), cores=cores, titles=n_titles,
                      t_embed_s=round(t_embed, 1), titles_per_s=round(n_titles / max(t_embed, 1e-9), 1),
                      best_k=k, silhouette=round(score, 4), t_total_s=round(total, 1)))
    spark.stop()


if __name__ == "__main__":
    main()
