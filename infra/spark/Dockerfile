# Единый образ для Spark master, воркеров и Jupyter.
# Официальный образ Apache Spark 3.5.8 (Scala 2.12, Java 17, Python 3, Ubuntu).
FROM spark:3.5.8-scala2.12-java17-python3-ubuntu

USER root

# Iceberg для Spark 3.5 — кладём jar прямо в образ, чтобы не качать его при каждом запуске.
ARG ICEBERG_VERSION=1.10.0
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/iceberg-spark-runtime-*.jar

# Python-библиотеки (одинаковые у драйвера и воркеров — это важно для pandas UDF).
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --default-timeout=180 --retries 10 -r /tmp/requirements.txt

# AI-компонент: torch только для CPU (~200 МБ вместо ~2 ГБ с CUDA) + sentence-transformers.
COPY requirements-ai.txt /tmp/requirements-ai.txt
RUN pip install --no-cache-dir --default-timeout=180 --retries 10 \
        torch==2.5.1 --index-url https://download.pytorch.org/whl/cpu \
 && pip install --no-cache-dir --default-timeout=180 --retries 10 -r /tmp/requirements-ai.txt

# Модель скачиваем один раз при сборке: воркерам не нужен интернет, и все берут одну и ту же версию.
ENV HF_HOME=/opt/models
RUN python3 -c "from sentence_transformers import SentenceTransformer; SentenceTransformer('sentence-transformers/all-MiniLM-L6-v2')" \
 && chmod -R a+rX /opt/models

# PySpark из поставки Spark, чтобы Jupyter видел ту же версию, что и кластер.
RUN ln -s /opt/spark/python/lib/py4j-*-src.zip /opt/spark/python/lib/py4j-src.zip
ENV SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:$PATH \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

# Общие настройки Spark: адрес кластера, HDFS и каталог Iceberg.
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

WORKDIR /workspace
