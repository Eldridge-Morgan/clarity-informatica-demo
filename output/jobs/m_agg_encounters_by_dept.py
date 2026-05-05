"""
PySpark job: m_agg_encounters_by_dept
Converted from Informatica PowerCenter mapping: m_agg_encounters_by_dept
Description: Aggregate encounter counts and avg LOS by department
  - Join PAT_ENC (master) + CLARITY_DEP (detail) on DEPARTMENT_ID (Normal Join = inner)
  - Aggregator: GROUP BY DEPARTMENT_ID, DEPARTMENT_NAME, COUNT(PAT_ENC_CSN_ID), AVG(LOS_DAYS)
Source: MySQL PAT_ENC, CLARITY_DEP
Target: Snowflake AGG_ENCOUNTERS_BY_DEPT
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("m_agg_encounters_by_dept").getOrCreate()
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
df_pat_enc = spark.read.jdbc(mysql_url, "PAT_ENC", properties=mysql_props)
df_clarity_dep = spark.read.jdbc(mysql_url, "CLARITY_DEP", properties=mysql_props)

# Select needed columns from PAT_ENC
df_enc = df_pat_enc.select(
    F.col("PAT_ENC_CSN_ID"),
    F.col("DEPARTMENT_ID").alias("ENC_DEPARTMENT_ID"),
    F.col("LOS_DAYS"),
)

# Joiner (Normal Join = inner): PAT_ENC + CLARITY_DEP on DEPARTMENT_ID
df_dep = df_clarity_dep.select(
    F.col("DEPARTMENT_ID"),
    F.col("DEPARTMENT_NAME"),
)
df_joined = df_enc.join(
    df_dep,
    df_enc["ENC_DEPARTMENT_ID"] == df_dep["DEPARTMENT_ID"],
    how="inner",
).drop("ENC_DEPARTMENT_ID")

# Aggregator: GROUP BY DEPARTMENT_ID, DEPARTMENT_NAME → COUNT, AVG LOS
df_agg = df_joined.groupBy(
    F.col("DEPARTMENT_ID"),
    F.col("DEPARTMENT_NAME"),
).agg(
    F.count(F.col("PAT_ENC_CSN_ID")).alias("ENCOUNTER_COUNT"),
    F.round(F.avg(F.col("LOS_DAYS")), 2).alias("AVG_LOS_DAYS"),
)

# Select target columns
df_target = df_agg.select(
    F.col("DEPARTMENT_ID"),
    F.col("DEPARTMENT_NAME"),
    F.col("ENCOUNTER_COUNT"),
    F.col("AVG_LOS_DAYS"),
)

# Write to Snowflake
df_target.write \
    .format("net.snowflake.spark.snowflake") \
    .options(**sf_options) \
    .option("dbtable", "AGG_ENCOUNTERS_BY_DEPT") \
    .mode("overwrite") \
    .save()

print("m_agg_encounters_by_dept: completed successfully")
spark.stop()
