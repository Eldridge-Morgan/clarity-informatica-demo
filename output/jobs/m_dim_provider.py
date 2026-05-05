"""
PySpark job: m_dim_provider
Converted from Informatica PowerCenter mapping: m_dim_provider
Description: Load DIM_PROVIDER from CLARITY_SER
Source: MySQL CLARITY_SER
Target: Snowflake DIM_PROVIDER
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("m_dim_provider").getOrCreate()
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

# Read source: CLARITY_SER
df_clarity_ser = spark.read.jdbc(mysql_url, "CLARITY_SER", properties=mysql_props)

# Pass-through expression (drop DEA_NUMBER which is not in target)
df_target = df_clarity_ser.select(
    F.col("PROV_ID"),
    F.col("PROV_NAME"),
    F.col("PROV_TYPE_C"),
    F.col("SPECIALTY_C"),
    F.col("NPI"),
    F.col("ACTIVE_STATUS"),
    F.col("STAFF_RESOURCE_YN"),
)

# Write to Snowflake
df_target.write \
    .format("net.snowflake.spark.snowflake") \
    .options(**sf_options) \
    .option("dbtable", "DIM_PROVIDER") \
    .mode("overwrite") \
    .save()

print("m_dim_provider: completed successfully")
spark.stop()
