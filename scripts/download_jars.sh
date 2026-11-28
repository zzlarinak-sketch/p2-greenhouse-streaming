#!/bin/bash
set -e
cd "$(dirname "$0")/.."
mkdir -p spark/jars spark/checkpoint

download() {
    file="$1"
    url="$2"
    if [ ! -s "spark/jars/$file" ]; then
        curl -fsSL --retry 3 "https://repo1.maven.org/maven2/$url" -o "spark/jars/$file"
    fi
}

download iceberg-spark-runtime-3.5_2.12-1.7.1.jar org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.7.1/iceberg-spark-runtime-3.5_2.12-1.7.1.jar
download iceberg-aws-bundle-1.7.1.jar org/apache/iceberg/iceberg-aws-bundle/1.7.1/iceberg-aws-bundle-1.7.1.jar
download spark-sql-kafka-0-10_2.12-3.5.3.jar org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar
download spark-token-provider-kafka-0-10_2.12-3.5.3.jar org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar
download kafka-clients-3.4.1.jar org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar
download commons-pool2-2.11.1.jar org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar
