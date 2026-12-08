# https://hub.docker.com/r/apache/spark
FROM apache/spark:4.3.0-python3

# kafka connector + dependencies
# -> versions must match spark 4.3.0 (kafka-clients 3.9.2, commons-pool2 2.13.1)
# https://central.sonatype.com/artifact/org.apache.spark/spark-sql-kafka-0-10_2.13/4.3.0
ADD \
    --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.3.0/spark-sql-kafka-0-10_2.13-4.3.0.jar \
    /opt/spark/jars/
ADD \
    --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.3.0/spark-token-provider-kafka-0-10_2.13-4.3.0.jar \
    /opt/spark/jars/
ADD \
    --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar \
    /opt/spark/jars/
ADD \
    --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar \
    /opt/spark/jars/

# s3a + dependencies
# -> versions must match hadoop 3.5.0, which is part of spark 4.3.0 (aws sdk 2.35.4, analyticsaccelerator 1.3.1)
# https://central.sonatype.com/artifact/org.apache.hadoop/hadoop-aws/3.5.0
ADD \
    --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.5.0/hadoop-aws-3.5.0.jar \
    /opt/spark/jars/
ADD \
    --chmod=644 \
    https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.35.4/bundle-2.35.4.jar \
    /opt/spark/jars/
ADD \
    --chmod=644 \
    https://repo1.maven.org/maven2/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.3.1/analyticsaccelerator-s3-1.3.1.jar \
    /opt/spark/jars/

# settings for every spark process
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY log4j2.properties /opt/spark/conf/log4j2.properties

# allow calling spark-submit and spark-class without the full path
ENV PATH=/opt/spark/bin:$PATH
