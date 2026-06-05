# Imagen base Spark 3.5.3 (misma versión que spark-streaming / train)
FROM eclipse-temurin:17-jdk-jammy
ARG SPARK_VERSION=3.5.3
ARG SPARK_HADOOP=3
ENV SPARK_HOME=/opt/spark \
    PATH="${PATH}:/opt/spark/bin"

RUN apt-get update && apt-get install -y --no-install-recommends curl procps \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${SPARK_HADOOP}.tgz" \
    | tar -xz -C /opt \
    && mv "/opt/spark-${SPARK_VERSION}-bin-hadoop${SPARK_HADOOP}" /opt/spark

WORKDIR /opt/spark
