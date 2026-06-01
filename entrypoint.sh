#!/bin/bash
set -e

if [ "$SPARK_MODE" = "master" ]; then
    exec $SPARK_HOME/bin/spark-class org.apache.spark.deploy.master.Master \
        --host spark-master \
        --port 7077 \
        --webui-port 8080

elif [ "$SPARK_MODE" = "worker" ]; then
    exec $SPARK_HOME/bin/spark-class org.apache.spark.deploy.worker.Worker \
        $SPARK_MASTER_URL

else
    exec "$@"
fi