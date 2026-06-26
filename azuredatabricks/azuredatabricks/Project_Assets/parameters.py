# Databricks notebook source
file_path = [
    {"filename": "orders"},
    {"filename": "customers"},
    {"filename": "products"},
    {"filename": "regions"}
]

# COMMAND ----------

dbutils.jobs.taskValues.set("folder_name", file_path)