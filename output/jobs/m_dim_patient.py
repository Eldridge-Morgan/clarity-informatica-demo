"""
PySpark job: m_dim_patient
Converted from Informatica PowerCenter mapping: m_dim_patient
Description: Load DIM_PATIENT from PATIENT with PCP provider lookup
  - Filter: active patients (DEATH_DATE IS NULL)
  - Lookup: PCP provider name from CLARITY_SER
  - Expressions: FULL_NAME (concat), AGE (years since birth), GENDER (decode SEX_C)
Source: MySQL PATIENT, CLARITY_SER
Target: Snowflake DIM_PATIENT
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("m_dim_patient").getOrCreate()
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
df_patient = spark.read.jdbc(mysql_url, "PATIENT", properties=mysql_props)
df_clarity_ser = spark.read.jdbc(mysql_url, "CLARITY_SER", properties=mysql_props)

# Filter: active patients (DEATH_DATE IS NULL)
# ISNULL(DEATH_DATE) in Informatica → col.isNull() in PySpark
df_filtered = df_patient.filter(F.col("DEATH_DATE").isNull())

# Lookup: PCP provider name from CLARITY_SER (left join on CUR_PCP_PROV_ID = PROV_ID)
df_pcp = df_clarity_ser.select(
    F.col("PROV_ID"),
    F.col("PROV_NAME").alias("PCP_PROVIDER_NAME"),
)
df_joined = df_filtered.join(
    df_pcp,
    df_filtered["CUR_PCP_PROV_ID"] == df_pcp["PROV_ID"],
    how="left",
).drop("PROV_ID")

# Expression: derive FULL_NAME, AGE, GENDER
# CONCAT(CONCAT(PAT_FIRST_NAME, ' '), PAT_LAST_NAME)
df_exp = df_joined.withColumn(
    "FULL_NAME",
    F.concat(F.col("PAT_FIRST_NAME"), F.lit(" "), F.col("PAT_LAST_NAME"))
)

# AGE: TRUNC(DATE_DIFF(SYSDATE, BIRTH_DATE, 'YY')) → floor((today - birth_date) / 365.25)
df_exp = df_exp.withColumn(
    "AGE",
    F.floor(F.datediff(F.current_date(), F.col("BIRTH_DATE")) / F.lit(365.25)).cast("int")
)

# GENDER: DECODE(SEX_C, 1, 'Female', 2, 'Male', 3, 'Nonbinary', 'Unknown')
df_exp = df_exp.withColumn(
    "GENDER",
    F.when(F.col("SEX_C") == 1, F.lit("Female"))
     .when(F.col("SEX_C") == 2, F.lit("Male"))
     .when(F.col("SEX_C") == 3, F.lit("Nonbinary"))
     .otherwise(F.lit("Unknown"))
)

# Select target columns
df_target = df_exp.select(
    F.col("PAT_ID"),
    F.col("PAT_MRN_ID"),
    F.col("PAT_FIRST_NAME"),
    F.col("PAT_LAST_NAME"),
    F.col("FULL_NAME"),
    F.col("BIRTH_DATE"),
    F.col("AGE"),
    F.col("GENDER"),
    F.col("ETHNIC_GROUP_C"),
    F.col("RACE_C"),
    F.col("ZIP"),
    F.col("STATE_C"),
    F.col("DEATH_DATE"),
    F.col("PCP_PROVIDER_NAME"),
    F.col("ADD_LINE_1"),
    F.col("CITY"),
    F.col("CREATED_AT"),
)

# Write to Snowflake
df_target.write \
    .format("net.snowflake.spark.snowflake") \
    .options(**sf_options) \
    .option("dbtable", "DIM_PATIENT") \
    .mode("overwrite") \
    .save()

print("m_dim_patient: completed successfully")
spark.stop()
