"""
PySpark job: m_fact_readmission
Converted from Informatica PowerCenter mapping: m_fact_readmission
Description: Load FACT_READMISSION from READMIT_30DAY joined with PAT_ENC, filter readmissions
  - Filter: READMIT_FLAG = 1
  - Joiner (Normal Join = inner): READMIT_30DAY (master) + PAT_ENC (detail) on PAT_ENC_CSN_ID
Source: MySQL READMIT_30DAY, PAT_ENC
Target: Snowflake FACT_READMISSION
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("m_fact_readmission").getOrCreate()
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
df_readmit = spark.read.jdbc(mysql_url, "READMIT_30DAY", properties=mysql_props)
df_pat_enc = spark.read.jdbc(mysql_url, "PAT_ENC", properties=mysql_props)

# Filter: READMIT_FLAG = 1
df_filtered = df_readmit.filter(F.col("READMIT_FLAG") == 1)

# Select only needed columns from PAT_ENC
df_enc = df_pat_enc.select(
    F.col("PAT_ENC_CSN_ID").alias("ENC_CSN_ID"),
    F.col("PAT_ID"),
    F.col("DEPARTMENT_ID"),
    F.col("DISCH_DISP_C"),
)

# Joiner (Normal Join = inner): READMIT_30DAY (master) + PAT_ENC (detail) on PAT_ENC_CSN_ID
df_joined = df_filtered.join(
    df_enc,
    df_filtered["PAT_ENC_CSN_ID"] == df_enc["ENC_CSN_ID"],
    how="inner",
).drop("ENC_CSN_ID")

# Select target columns
df_target = df_joined.select(
    F.col("PAT_ENC_CSN_ID"),
    F.col("PAT_ID"),
    F.col("DEPARTMENT_ID"),
    F.col("READMIT_FLAG"),
    F.col("READMIT_DAYS"),
    F.col("INDEX_ADMISSION_DATE"),
    F.col("READMIT_DATE"),
    F.col("DISCH_DISP_C"),
)

# Write to Snowflake
df_target.write \
    .format("net.snowflake.spark.snowflake") \
    .options(**sf_options) \
    .option("dbtable", "FACT_READMISSION") \
    .mode("overwrite") \
    .save()

print("m_fact_readmission: completed successfully")
spark.stop()
