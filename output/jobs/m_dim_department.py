"""
PySpark job: m_dim_department
Converted from Informatica PowerCenter mapping: m_dim_department
Description: Load DIM_DEPARTMENT from CLARITY_DEP with derived DEPT_LABEL
Source: MySQL CLARITY_DEP
Target: Snowflake DIM_DEPARTMENT
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("m_dim_department").getOrCreate()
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

# Read source: CLARITY_DEP
df_clarity_dep = spark.read.jdbc(mysql_url, "CLARITY_DEP", properties=mysql_props)

# Expression: derive DEPT_LABEL
# IIF(ISNULL(DEPT_ABBREVIATION), DEPARTMENT_NAME, CONCAT(CONCAT(DEPT_ABBREVIATION, ' - '), DEPARTMENT_NAME))
df_exp = df_clarity_dep.withColumn(
    "DEPT_LABEL",
    F.when(
        F.col("DEPT_ABBREVIATION").isNull(),
        F.col("DEPARTMENT_NAME")
    ).otherwise(
        F.concat(F.col("DEPT_ABBREVIATION"), F.lit(" - "), F.col("DEPARTMENT_NAME"))
    )
)

# Select target columns
df_target = df_exp.select(
    F.col("DEPARTMENT_ID"),
    F.col("DEPARTMENT_NAME"),
    F.col("DEPT_LABEL"),
    F.col("SPECIALTY_C"),
    F.col("CENTER_C"),
    F.col("REV_LOC_ID"),
    F.col("SERV_AREA_ID"),
    F.col("DEPT_ABBREVIATION"),
)

# Write to Snowflake
df_target.write \
    .format("net.snowflake.spark.snowflake") \
    .options(**sf_options) \
    .option("dbtable", "DIM_DEPARTMENT") \
    .mode("overwrite") \
    .save()

print("m_dim_department: completed successfully")
spark.stop()
