# Airflow + Java 17 + pyspark (driver Spark client mode) + Iceberg jars + dbt-trino (venv riêng)
ARG AIRFLOW_BASE_IMAGE=apache/airflow:3.3.2-python3.12
FROM ${AIRFLOW_BASE_IMAGE}
ARG SPARK_VERSION
ARG ICEBERG_VERSION
ARG AIRFLOW_VERSION=3.3.2
ARG PYTHON_VERSION=3.12

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /usr/lib/jvm/java-17 \
 && mkdir -p /opt/dbt-venv && chown airflow: /opt/dbt-venv \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
 && pip uninstall -y pyspark-client \
 && pip install --no-cache-dir "pyspark==${SPARK_VERSION}"
# Ghi chú: provider apache-spark kéo theo pyspark-client 4.x (Spark Connect) dùng chung thư mục `pyspark`
# với pyspark 3.5 -> gỡ đi. SparkSubmitOperator chỉ cần lệnh spark-submit của pyspark 3.5 (khớp cụm Spark).

# Jar cho driver Spark (cùng bộ với image Spark)
RUN set -eux; J="$(python -c 'import pyspark,os;print(os.path.join(os.path.dirname(pyspark.__file__),"jars"))')"; \
    M=https://repo1.maven.org/maven2; cd "$J"; \
    for u in \
      org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
      org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar ; do \
      curl -sfLO "$M/$u"; \
    done

# dbt trong venv riêng để không xung đột thư viện với Airflow
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir "dbt-core~=1.12.0" "dbt-trino~=1.12.0"
