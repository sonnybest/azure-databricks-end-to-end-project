# Databricks notebook source
# MAGIC %md
# MAGIC ## Data Reading

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG databrickspro;
# MAGIC USE SCHEMA silver;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **orders**

# COMMAND ----------

df_orders = spark.read.format("parquet")\
    .load("abfss://bronze@storageaccountdbt.dfs.core.windows.net/orders")
display(df_orders)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Transformations

# COMMAND ----------

# Drop the rescued data column
df_orders = df_orders.drop("_rescued_data")
display(df_orders)

# COMMAND ----------

# Add year, month, day columns for downstream reporting
df_orders = df_orders.withColumn("year", year("order_date"))\
    .withColumn("month", month("order_date"))\
    .withColumn("day", dayofmonth("order_date"))

display(df_orders)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Python Classes - OOP

# COMMAND ----------

class WindowFun:
    def __init__(self, df):
        self.df = df

    def row_number(self, partition_by, order_by):
        return self.df.withColumn("row_number", row_number().over(Window.partitionBy(partition_by).orderBy(order_by)))

    def rank(self, partition_by, order_by):
        return self.df.withColumn("rank", rank().over(Window.partitionBy(partition_by).orderBy(order_by)))

    def dense_rank(self, partition_by,order_by):
        return self.df.withColumn("dense_rank", dense_rank().over(Window.partitionBy(partition_by).orderBy(order_by)))


# COMMAND ----------

win = WindowFun(df_orders)
win.row_number("year", "order_id").display()


# COMMAND ----------

# Write to delta format
df_orders.write.format("delta")\
    .mode("overwrite")\
    .saveAsTable("orders")

# COMMAND ----------

# MAGIC %md
# MAGIC **silver**

# COMMAND ----------

df_customers = spark.read.format("parquet")\
    .load("abfss://bronze@storageaccountdbt.dfs.core.windows.net/customers")

# Drop the rescued data column
df_customers = df_customers.drop("_rescued_data")
display(df_customers)


# COMMAND ----------

# Extract the domains from the customers emails
df_customers = df_customers.withColumn("domain", split("email", "@")[1])\
    .withColumn('username', split('email', '@')[0])\
    .withColumn("fullname", concat_ws(" ", "first_name", "last_name"))

display(df_customers)

# COMMAND ----------

# Write to delta format
df_customers.write.format("delta")\
    .mode("overwrite")\
    .saveAsTable("customers")

# COMMAND ----------

# MAGIC %md
# MAGIC **products**

# COMMAND ----------

df_products = spark.read.format("parquet")\
    .load("abfss://bronze@storageaccountdbt.dfs.core.windows.net/products")\
    .drop("_rescued_data")

display(df_products)
# Write to delta format


# COMMAND ----------

df_products.createOrReplaceTempView("products")

# COMMAND ----------

# MAGIC %md
# MAGIC ## FUNCTIONS

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION discount_price(price DOUBLE)
# MAGIC RETURNS DOUBLE
# MAGIC RETURN price * 0.95

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT product_id, price, discount_price(price) discounted_price
# MAGIC FROM products;

# COMMAND ----------

df_products = df_products.selectExpr(
    "*",
    "discount_price(price) as discount_price"
)

display(df_products)

# COMMAND ----------

df_products.write.format("delta")\
    .mode("overwrite")\
    .saveAsTable("products")

# COMMAND ----------

# MAGIC %md
# MAGIC **regions**

# COMMAND ----------

df_regions = spark.read.format("parquet")\
    .load("abfss://bronze@storageaccountdbt.dfs.core.windows.net/regions")\
    .drop("_rescued_data")

display(df_regions)
# Write to delta format


# COMMAND ----------

df_regions.write.format("delta")\
    .mode("overwrite")\
    .saveAsTable("regions")
