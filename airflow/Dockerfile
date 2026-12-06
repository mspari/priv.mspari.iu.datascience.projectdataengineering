# airflow + a spark client: the spark tasks run spark-submit, their drivers run in airflow
FROM dlmdsede02/spark:1.0 AS spark

FROM apache/airflow:3.3.2

USER root
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk
ENV SPARK_HOME=/opt/spark
ENV PATH=/opt/spark/bin:/opt/java/openjdk/bin:$PATH

USER airflow