"""
PySpark job: m_fact_order
Converted from Informatica PowerCenter mapping: m_fact_order
Description: Load FACT_ORDER from ORDER_PROC with ordering provider lookup
  - Lookup: provider name from CLARITY_SER on ORDERING_PROV_ID = PROV_ID
Source: MySQL ORDER_PROC, CLARITY_SER
Target: Snowflake FACT_ORDER
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("m_fact_order").getOrCreate()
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
df_order_proc = spark.read.jdbc(mysql_url, "ORDER_PROC", properties=mysql_props)
df_clarity_ser = spark.read.jdbc(mysql_url, "CLARITY_SER", properties=mysql_props)

# Lookup: ordering provider name from CLARITY_SER (left join)
df_prov = df_clarity_ser.select(
    F.col("PROV_ID"),
    F.col("PROV_NAME").alias("ORDERING_PROV_NAME"),
)
df_joined = df_order_proc.join(
    df_prov,
    df_order_proc["ORDERING_PROV_ID"] == df_prov["PROV_ID"],
    how="left",
).drop("PROV_ID")

# Select target columns
df_target = df_joined.select(
    F.col("ORDER_PROC_ID"),
    F.col("PAT_ENC_CSN_ID"),
    F.col("PAT_ID"),
    F.col("ORDER_TYPE_C"),
    F.col("PROC_ID"),
    F.col("PROC_NAME"),
    F.col("ORDER_STATUS_C"),
    F.col("ORDER_TIME"),
    F.col("RESULT_TIME"),
    F.col("ORDERING_PROV_ID"),
    F.col("ORDERING_PROV_NAME"),
)

# Write to Snowflake
df_target.write \
    .format("net.snowflake.spark.snowflake") \
    .options(**sf_options) \
    .option("dbtable", "FACT_ORDER") \
    .mode("overwrite") \
    .save()

print("m_fact_order: completed successfully")
spark.stop()
