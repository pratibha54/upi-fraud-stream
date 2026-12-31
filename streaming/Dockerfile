# Spark image for the fraud detector: adds the Python libraries the job
# uses and bakes in the Kafka and Postgres jars, so nothing is downloaded
# when the job starts.
FROM apache/spark:3.5.3-python3

USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 pandas==2.0.3 pyarrow==17.0.0

ARG MAVEN=https://repo1.maven.org/maven2
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/spark/jars/

# The checkpoint volume takes this folder's owner, so Spark can write to it.
RUN mkdir -p /opt/app/checkpoints && chown -R spark:spark /opt/app
USER spark
