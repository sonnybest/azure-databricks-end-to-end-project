from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
# Expectations
my_rules = {
  'rule1': "product_id IS NOT NULL",
  'rule2': "product_name IS NOT NULL"
}

# Create Streaming Table
@dp.table(name="DimProducts_stage")
@dp.expect_all_or_drop(my_rules)
def dim_products():
  df = spark.readStream.option("skipChangeCommits", "true").table("databrickspro.silver.products")
  return df

@dp.temporary_view(name="DimProducts_view")
def vw_products():
  df = spark.readStream.table("DimProducts_stage")
  return df

dp.create_streaming_table("databrickspro.gold.DimProducts")


dp.create_auto_cdc_flow(
  target = "databrickspro.gold.DimProducts",
  source = "DimProducts_view",
  keys = ["product_id"],
  sequence_by = "product_id",
  stored_as_scd_type = 2
)
