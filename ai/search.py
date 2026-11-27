"""
GitHub Pulse — семантический поиск по заголовкам issues и PR трендовых репозиториев.

Запрос превращается в вектор той же моделью MiniLM, а сходство с каждым заголовком
считается в Spark распределённо (скалярное произведение нормированных векторов = косинусное сходство).
Ищет по смыслу, а не по словам: «app crashes on startup» найдёт и «segfault when launching».

Запуск (из папки infra), после ai/embed_cluster.py:
    docker compose exec spark-master spark-submit /workspace/ai/search.py "memory leak when loading a model on GPU"
    docker compose exec spark-master spark-submit /workspace/ai/search.py "docker build fails on arm64" --k 15
"""
import argparse
import time

from pyspark.sql import SparkSession, functions as F
from sentence_transformers import SentenceTransformer

MODEL = "sentence-transformers/all-MiniLM-L6-v2"


def table_exists(spark, name):
    try:
        spark.table(name).limit(0).collect()
        return True
    except Exception:  # noqa: BLE001
        return False


def main():
    p = argparse.ArgumentParser(description="Semantic search over gh.title_embeddings")
    p.add_argument("query", help="what to look for, in plain words (English works best)")
    p.add_argument("--k", type=int, default=10, help="how many results (default 10)")
    a = p.parse_args()

    spark = SparkSession.builder.appName("github-pulse-search").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    q = SentenceTransformer(MODEL, device="cpu").encode(a.query, normalize_embeddings=True).tolist()
    q_col = F.array(*[F.lit(float(x)) for x in q])

    t = time.time()
    scored = (spark.table("gh.title_embeddings")
              .withColumn("score", F.aggregate(F.zip_with("embedding", q_col, lambda x, y: x * y),
                                               F.lit(0.0), lambda acc, x: acc + x)))
    if table_exists(spark, "gh.repo_topics"):
        scored = scored.join(spark.table("gh.repo_topics").select("repo_id", "top_words"), "repo_id", "left")
    else:
        scored = scored.withColumn("top_words", F.lit(None).cast("string"))
    top = (scored.orderBy(F.desc("score")).limit(a.k)
           .select(F.round("score", 3).alias("score"), "repo_name", "label", "title", "top_words")
           .collect())

    print(f"\nQuery: {a.query}   ({time.time() - t:.1f}s over the cluster)\n")
    for i, r in enumerate(top, 1):
        label = f"[{r['label']}]" if r["label"] else ""
        print(f"{i:>2}. {r['score']:.3f}  {r['repo_name']} {label}")
        print(f"      {r['title'][:110]}")
    spark.stop()


if __name__ == "__main__":
    main()
