# Spark 3.5.3 (Java 17, Python 3.10) with what the fraud detector needs:
#  - the Kafka connector jars, baked in so spark-submit needs no --packages download
#  - pandas + pyarrow for applyInPandasWithState, psycopg2 for the Postgres sinks
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

ARG MAVEN=https://repo1.maven.org/maven2
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/

COPY streaming/requirements.txt /tmp/requirements-streaming.txt
COPY generator/requirements.txt /tmp/requirements-generator.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements-streaming.txt -r /tmp/requirements-generator.txt pytest==8.3.3

# Checkpoints live on a named volume mounted here; a new volume copies this owner.
RUN mkdir -p /checkpoints && chown spark:spark /checkpoints

ENV PYTHONPATH=/opt/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
WORKDIR /opt/app
USER spark
