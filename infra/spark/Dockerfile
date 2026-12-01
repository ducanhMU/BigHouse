# Spark + Iceberg runtime + S3. Jar đóng sẵn trong image, không tải lúc chạy.
ARG SPARK_BASE_IMAGE=apache/spark:3.5.10-java17-python3
FROM ${SPARK_BASE_IMAGE}
ARG ICEBERG_VERSION
USER root
RUN set -eux; cd /opt/spark/jars; \
    M=https://repo1.maven.org/maven2; \
    for u in \
      org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
      org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar ; do \
      wget -q "$M/$u"; \
    done; \
    mkdir -p /opt/spark/spark-events && chown spark:spark /opt/spark/spark-events
COPY conf/ /opt/spark/conf/
USER spark
