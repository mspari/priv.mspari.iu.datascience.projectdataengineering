FROM apache/spark:4.3.0-python3

# kafka connector + dependencies
# > https://central.sonatype.com/artifact/org.apache.spark/spark-sql-kafka-0-10_2.13/4.3.0
ADD \
    --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.3.0/spark-sql-kafka-0-10_2.13-4.3.0.jar \
    /opt/spark/jars/
