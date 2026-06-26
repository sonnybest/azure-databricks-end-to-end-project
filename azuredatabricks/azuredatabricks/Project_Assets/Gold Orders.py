# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Orders Table

# COMMAND ----------

# MAGIC %md
# MAGIC #### Data Reading

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG databrickspro;
# MAGIC USE SCHEMA silver;

# COMMAND ----------

df_orders = spark.sql("SELECT * FROM orders")
display(df_orders)

# COMMAND ----------

df_customers = spark.sql("SELECT DimCustomerKey, customer_id FROM databrickspro.gold.dimcustomers")
df_products = spark.sql("SELECT product_id as DimProductKey, product_id FROM databrickspro.gold.dimproducts")

# COMMAND ----------



# COMMAND ----------

df_fact = df_orders.join(df_customers, df_orders.customer_id == df_customers.customer_id, "left").join(df_products, df_orders.product_id == df_products.product_id, "left")\
    .drop("customer_id", "product_id")

# COMMAND ----------

display(df_fact)

# COMMAND ----------

# MAGIC %md
# MAGIC ### UPSERT INTO FACT TABLE

# COMMAND ----------

from delta.tables import DeltaTable


# COMMAND ----------

if spark.catalog.tableExists("databrickspro.gold.FactOrders"):
    dlt_obj = DeltaTable.forName(spark, "databrickspro.gold.FactOrders")
    dlt_obj.alias("t").merge(df_fact.alias("s"), "t.order_id = s.order_id AND t.DimCustomerKey = s.DimCustomerKey AND t.DimProductKey = s.DimProductKey")\
        .whenMatchedUpdateAll()\
        .whenNotMatchedInsertAll()\
        .execute() 
else:
    df_fact.write.format("delta").saveAsTable("databrickspro.gold.FactOrders")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM databrickspro.gold.factorders