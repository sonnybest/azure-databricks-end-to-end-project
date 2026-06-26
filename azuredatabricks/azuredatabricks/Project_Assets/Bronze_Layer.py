# Databricks notebook source
# MAGIC %md
# MAGIC ## Data Reading

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import *

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG databrickspro;
# MAGIC USE SCHEMA bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP VOLUME IF EXISTS raw;
# MAGIC CREATE VOLUME raw;

# COMMAND ----------

# MAGIC %md
# MAGIC ## USING PARAMETERS TO ENABLE DYNAMIC CAPABILITIES

# COMMAND ----------

dbutils.widgets.text("file_name", "")

# COMMAND ----------

filename = dbutils.widgets.get("file_name")
print(filename)

# COMMAND ----------

checkpoint_path = f"abfss://bronze@storageaccountdbt.dfs.core.windows.net/checkpoint_{filename}"
file_path = f"abfss://source@storageaccountdbt.dfs.core.windows.net/{filename}"
output_path = f"abfss://bronze@storageaccountdbt.dfs.core.windows.net/{filename}"


# COMMAND ----------


df = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format", "parquet")\
    .option("cloudFiles.schemaLocation", checkpoint_path)\
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")\
    .option("cloudFiles.maxFilesPerTrigger", 1)\
    .load(file_path)

df.writeStream.format("parquet")\
    .outputMode("append")\
    .option("checkpointLocation", checkpoint_path)\
    .option("path", output_path)\
    .trigger(once=True)\
    .start()

# COMMAND ----------

df = spark.read.format("parquet")\
    .load(output_path)
display(df)