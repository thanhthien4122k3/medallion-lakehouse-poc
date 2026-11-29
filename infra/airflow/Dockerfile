# Mục 1.3: Airflow 2.6 kèm Spark 3.4.1 (PySpark), Delta Lake 2.4 và hadoop-aws 3.3.4.
# Spark chạy trong cùng container với Airflow; DAG gọi spark-submit qua BashOperator.

# Java 11 lấy từ image Temurin thay vì apt: apt của base image (Debian bullseye) báo 404
# và nguồn pgdg hỏng, nên không dùng apt để cài JRE.
FROM eclipse-temurin:11-jre AS jre

FROM apache/airflow:2.6.3-python3.10

USER root
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk

USER airflow
RUN pip install --no-cache-dir pyspark==3.4.1 delta-spark==2.4.0

# Jar Delta và S3A bổ sung, đặt vào thư mục jars của Spark để spark-submit tự nạp.
ENV SPARK_HOME=/home/airflow/.local/lib/python3.10/site-packages/pyspark
RUN JARS=$SPARK_HOME/jars \
    && curl -fsSL -o $JARS/delta-core_2.12-2.4.0.jar https://repo1.maven.org/maven2/io/delta/delta-core_2.12/2.4.0/delta-core_2.12-2.4.0.jar \
    && curl -fsSL -o $JARS/delta-storage-2.4.0.jar https://repo1.maven.org/maven2/io/delta/delta-storage/2.4.0/delta-storage-2.4.0.jar \
    && curl -fsSL -o $JARS/hadoop-aws-3.3.4.jar https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    && curl -fsSL -o $JARS/aws-java-sdk-bundle-1.12.262.jar https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

ENV PATH=$SPARK_HOME/bin:$PATH
