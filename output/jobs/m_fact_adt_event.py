"""
PySpark job: m_fact_adt_event
Converted from Informatica PowerCenter mapping: m_fact_adt_event
Description: Load FACT_ADT_EVENT from CLARITY_ADT with department name lookup
  - Lookup: department name from CLARITY_DEP on DEPARTMENT_ID
Source: MySQL CLARITY_ADT, CLARITY_DEP
Target: Snowflake FACT_ADT_EVENT
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("m_fact_adt_event").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Source (MySQL) connection
mysql_url = (
    f"jdbc:mysql://{os.environ['MYSQL_HOST']}:{os.environ['MYSQL_PORT']}"
    f"/{os.environ['MYSQL_DATABASE']}"
)
mysql_props = {
    "user": os.environ["MYSQL_USER"],
    "password": os.environ["MYSQL_PASSWORD"],
    "driver": "com.mysql.cj.jdbc.Driver",
}

# Target (Snowflake) connection options
sf_options = {
    "sfURL": os.environ["SNOWFLAKE_ACCOUNT"] + ".snowflakecomputing.com",
    "sfUser": os.environ["SNOWFLAKE_USER"],
    "sfPassword": os.environ["SNOWFLAKE_PASSWORD"],
    "sfDatabase": os.environ["SNOWFLAKE_DATABASE"],
    "sfSchema": os.environ.get("SNOWFLAKE_SCHEMA", "PUBLIC"),
    "sfWarehouse": os.environ["SNOWFLAKE_WAREHOUSE"],
}
if os.environ.get("SNOWFLAKE_ROLE"):
    sf_options["sfRole"] = os.environ["SNOWFLAKE_ROLE"]

# Read sources
df_clarity_adt = spark.read.jdbc(mysql_url, "CLARITY_ADT", properties=mysql_props)
df_clarity_dep = spark.read.jdbc(mysql_url, "CLARITY_DEP", properties=mysql_props)

# Lookup: department name from CLARITY_DEP (left join on DEPARTMENT_ID)
df_dep = df_clarity_dep.select(
    F.col("DEPARTMENT_ID").alias("DEP_DEPARTMENT_ID"),
    F.col("DEPARTMENT_NAME"),
)
df_joined = df_clarity_adt.join(
    df_dep,
    df_clarity_adt["DEPARTMENT_ID"] == df_dep["DEP_DEPARTMENT_ID"],
    how="left",
).drop("DEP_DEPARTMENT_ID")

# Select target columns
df_target = df_joined.select(
    F.col("EVENT_ID"),
    F.col("PAT_ENC_CSN_ID"),
    F.col("EFFECTIVE_TIME"),
    F.col("EVENT_TYPE_C"),
    F.col("DEPARTMENT_ID"),
    F.col("DEPARTMENT_NAME"),
    F.col("BED_ID"),
    F.col("ROOM_ID"),
    F.col("XFER_IN_EVENT_ID"),
)

# Write to Snowflake
df_target.write \
    .format("net.snowflake.spark.snowflake") \
    .options(**sf_options) \
    .option("dbtable", "FACT_ADT_EVENT") \
    .mode("overwrite") \
    .save()

print("m_fact_adt_event: completed successfully")
spark.stop()
