# Databricks notebook source
# MAGIC %md
# MAGIC ## Data Reading

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM factorders

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG databrickspro;
# MAGIC USE SCHEMA gold;

# COMMAND ----------

if spark.catalog.tableExists("databrickspro.gold.DimCustomers"):
    init_load_flag = 0
else:
    init_load_flag = 1

# COMMAND ----------

if init_load_flag == 0:
    df_old = spark.sql("""
                   SELECT DimCustomerKey, customer_id, create_date, update_date
                   FROM DimCustomers
                   """)
else:
    df_old = spark.sql("""
                   SELECT 0 DimCustomerKey, 0 customer_id, 0 create_date, 0 update_date
                   FROM databrickspro.silver.customers
                   WHERE 1 == 0
                   """
    )

# COMMAND ----------

df_old = df_old.withColumnsRenamed({"customer_id": "old_customer_id", "DimCustomerKey": "old_DimCustomerKey", "create_date": "old_create_date", "update_date": "old_update_date"})

# COMMAND ----------

display(df_old)

# COMMAND ----------

df_customers = spark.sql("select * from databrickspro.silver.customers")


# COMMAND ----------

display(df_customers)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Create Surrogate Keys

# COMMAND ----------

df_customers = df_customers.dropDuplicates(subset=["customer_id"])\
    .withColumn("DimCustomerKey", monotonically_increasing_id() + 1)

display(df_customers)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Separating old records from new records

# COMMAND ----------

df_join = df_customers.join(df_old, df_customers.customer_id == df_old.old_customer_id, "left")

# COMMAND ----------

df_new = df_join.where(df_join.old_DimCustomerKey.isNull())

df_old = df_join.where(df_join.old_DimCustomerKey.isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC #### Preparing df_old

# COMMAND ----------

# Drop all columns that are not needed
df_old = df_old.drop("old_DimCustomerKey", "old_customer_id", "old_update_date")

# Rename old_create_date to create_date
df_old = df_old.withColumnRenamed("old_create_date", "create_date")
df_old = df_old.withColumn("create_date", to_timestamp("create_date"))

# Recreate `update_date` column with current timestamp
df_old = df_old.withColumn("update_date", current_timestamp())

display(df_old)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Preparing df_old

# COMMAND ----------

display(df_new)

# COMMAND ----------

# Drop all columns that are not needed
df_new = df_new.drop("old_DimCustomerKey", "old_customer_id", "old_create_date", "old_update_date")

# Recreate `create_date` `update_date` column with current timestamp
df_new = df_new.withColumns({
    "create_date": current_timestamp(),
    "update_date": current_timestamp()})

display(df_new)

# COMMAND ----------

df_new = df_new.withColumn("DimCustomerKey", monotonically_increasing_id() + 1)
display(df_new)

# COMMAND ----------

# MAGIC %md
# MAGIC ###### Max Surrogate Key

# COMMAND ----------

if init_load_flag == 1:
    max_surrogate_key = 0
else:
    df_maxsur = spark.sql("SELECT MAX(DimCustomerKey) as max_surrogate_key FROM DimCustomers")
    max_surrogate_key = df_maxsur.collect()[0]['max_surrogate_key']

# COMMAND ----------

df_new = df_new.withColumn("DimCustomerKey", lit(max_surrogate_key + col("DimCustomerKey")))

# COMMAND ----------

display(df_new)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Union of df_old and df_new

# COMMAND ----------

display(df_old)

# COMMAND ----------

df_final = df_new.unionByName(df_old)

display(df_final)

# COMMAND ----------

# MAGIC %md
# MAGIC ### SCD Type 1

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

# %sql
# DROP TABLE DimCustomers;

# COMMAND ----------

if spark.catalog.tableExists("DimCustomers"):
    dlt_obj = DeltaTable.forName(spark, "databrickspro.gold.DimCustomers")
    dlt_obj.alias('trg').merge(df_final.alias('src'), 'trg.DimCustomerKey = src.DimCustomerKey')\
    .whenMatchedUpdateAll()\
    .whenNotMatchedInsertAll()\
    .execute()
else:
    df_final.write.mode("overwrite")\
            .saveAsTable("databrickspro.gold.DimCustomers")

    

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM DimCustomers