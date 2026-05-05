"""
PySpark job: m_dim_diagnosis
Converted from Informatica PowerCenter mapping: m_dim_diagnosis
Description: Load DIM_DIAGNOSIS from CLARITY_EDG
Source: MySQL CLARITY_EDG
Target: Snowflake DIM_DIAGNOSIS
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("m_dim_diagnosis").getOrCreate()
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

# Read source: CLARITY_EDG
df_clarity_edg = spark.read.jdbc(mysql_url, "CLARITY_EDG", properties=mysql_props)

# Pass-through expression (no transformations needed)
df_target = df_clarity_edg.select(
    F.col("DX_ID"),
    F.col("DX_NAME"),
    F.col("ICD10_CODE"),
    F.col("ICD9_CODE"),
    F.col("REF_BILL_CODE"),
)

# Write to Snowflake
df_target.write \
    .format("net.snowflake.spark.snowflake") \
    .options(**sf_options) \
    .option("dbtable", "DIM_DIAGNOSIS") \
    .mode("overwrite") \
    .save()

print("m_dim_diagnosis: completed successfully")
spark.stop()
