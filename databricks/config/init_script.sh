#!/bin/bash


echo "Starting Databricks cluster initialization for HR Data Pipeline..."

/databricks/python/bin/pip install spark-xml

/databricks/python/bin/pip install pytest

echo "spark.sql.adaptive.enabled true" >> /databricks/spark/conf/spark-defaults.conf
echo "spark.sql.adaptive.coalescePartitions.enabled true" >> /databricks/spark/conf/spark-defaults.conf
echo "spark.sql.adaptive.advisoryPartitionSizeInBytes 128MB" >> /databricks/spark/conf/spark-defaults.conf

mkdir -p /tmp/spark-xml-cache
chmod 777 /tmp/spark-xml-cache

echo "export SPARK_XML_CACHE_DIR=/tmp/spark-xml-cache" >> /etc/environment

echo "Databricks cluster initialization completed successfully!"
