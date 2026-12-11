# airflow + a spark client: the spark tasks run spark-submit, their drivers run in airflow
FROM dlmdsede02/spark:1.0 AS spark

# https://hub.docker.com/r/apache/airflow
# -> python 3.10 like the spark image: driver (airflow) and executors (workers) need the same python version
FROM apache/airflow:3.3.2-python3.10

# copy java and spark from the spark image
# -> root is needed to write to /opt, afterwards back to the airflow user
USER root
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk
ENV SPARK_HOME=/opt/spark

# allow calling spark-submit and java without the full path
ENV PATH=/opt/spark/bin:/opt/java/openjdk/bin:$PATH

USER airflow
