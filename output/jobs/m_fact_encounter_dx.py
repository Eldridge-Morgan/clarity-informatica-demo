"""
PySpark job: m_fact_encounter_dx
Converted from Informatica PowerCenter mapping: m_fact_encounter_dx
Description: Join PAT_ENC with HSP_ACCT_DX_LIST and lookup CLARITY_EDG for ICD codes
  - Join PAT_ENC (master) + HSP_ACCT_DX_LIST (detail) on PAT_ENC_CSN_ID (Normal Join → inner)
  - Lookup: diagnosis details from CLARITY_EDG on DX_ID
Source: MySQL PAT_ENC, HSP_ACCT_DX_LIST, CLARITY_EDG
Target: Snowflake FACT_ENCOUNTER_DX
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("m_fact_encounter_dx").getOrCreate()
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
df_hsp_dx = spark.read.jdbc(mysql_url, "HSP_ACCT_DX_LIST", properties=mysql_props)
df_clarity_edg = spark.read.jdbc(mysql_url, "CLARITY_EDG", properties=mysql_props)

# Select only needed columns from PAT_ENC
df_enc = df_pat_enc.select(
    F.col("PAT_ENC_CSN_ID").alias("ENC_CSN_ID"),
    F.col("PAT_ID"),
    F.col("CONTACT_DATE"),
    F.col("DEPARTMENT_ID"),
)

# Joiner (Normal Join = inner) PAT_ENC + HSP_ACCT_DX_LIST on PAT_ENC_CSN_ID
df_joined = df_enc.join(
    df_hsp_dx,
    df_enc["ENC_CSN_ID"] == df_hsp_dx["PAT_ENC_CSN_ID"],
    how="inner",
).drop("ENC_CSN_ID")

# Lookup: diagnosis details from CLARITY_EDG (left join on DX_ID)
df_edg = df_clarity_edg.select(
    F.col("DX_ID").alias("EDG_DX_ID"),
    F.col("DX_NAME"),
    F.col("ICD10_CODE"),
    F.col("ICD9_CODE"),
)
df_with_dx = df_joined.join(
    df_edg,
    df_joined["DX_ID"] == df_edg["EDG_DX_ID"],
    how="left",
).drop("EDG_DX_ID")

# Select target columns
df_target = df_with_dx.select(
    F.col("PAT_ENC_CSN_ID"),
    F.col("PAT_ID"),
    F.col("CONTACT_DATE"),
    F.col("LINE"),
    F.col("DX_ID"),
    F.col("DX_NAME"),
    F.col("ICD10_CODE"),
    F.col("ICD9_CODE"),
    F.col("PRIMARY_DX_YN"),
    F.col("ADMIT_DX_YN"),
)

# Write to Snowflake
df_target.write \
    .format("net.snowflake.spark.snowflake") \
    .options(**sf_options) \
    .option("dbtable", "FACT_ENCOUNTER_DX") \
    .mode("overwrite") \
    .save()

print("m_fact_encounter_dx: completed successfully")
spark.stop()
