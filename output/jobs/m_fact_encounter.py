"""
PySpark job: m_fact_encounter
Converted from Informatica PowerCenter mapping: m_fact_encounter
Description: Load FACT_ENCOUNTER from PAT_ENC with department lookup, filter completed encounters
  - Filter: APPT_STATUS_C = 2 (completed)
  - Lookup: department name from CLARITY_DEP
  - Expression: derive ENC_TYPE (DECODE ENC_TYPE_C), compute LOS_DAYS (IIF with DATE_DIFF)
Source: MySQL PAT_ENC, CLARITY_DEP
Target: Snowflake FACT_ENCOUNTER
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("m_fact_encounter").getOrCreate()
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

# Filter: completed encounters (APPT_STATUS_C = 2)
df_filtered = df_pat_enc.filter(F.col("APPT_STATUS_C") == 2)

# Lookup: department name from CLARITY_DEP (left join on DEPARTMENT_ID)
df_dep = df_clarity_dep.select(
    F.col("DEPARTMENT_ID").alias("DEP_DEPARTMENT_ID"),
    F.col("DEPARTMENT_NAME"),
)
df_joined = df_filtered.join(
    df_dep,
    df_filtered["DEPARTMENT_ID"] == df_dep["DEP_DEPARTMENT_ID"],
    how="left",
).drop("DEP_DEPARTMENT_ID")

# Expression: ENC_TYPE from DECODE(ENC_TYPE_C, 1, 'Office Visit', 2, 'ED Visit', 3, 'Inpatient', 4, 'Telehealth', 5, 'Procedure', 'Other')
df_exp = df_joined.withColumn(
    "ENC_TYPE",
    F.when(F.col("ENC_TYPE_C") == 1, F.lit("Office Visit"))
     .when(F.col("ENC_TYPE_C") == 2, F.lit("ED Visit"))
     .when(F.col("ENC_TYPE_C") == 3, F.lit("Inpatient"))
     .when(F.col("ENC_TYPE_C") == 4, F.lit("Telehealth"))
     .when(F.col("ENC_TYPE_C") == 5, F.lit("Procedure"))
     .otherwise(F.lit("Other"))
)

# Expression: LOS_DAYS
# IIF(ISNULL(IN_LOS_DAYS), IIF(NOT ISNULL(HOSP_ADMSN_TIME) AND NOT ISNULL(HOSP_DISCH_TIME),
#     DATE_DIFF(HOSP_DISCH_TIME, HOSP_ADMSN_TIME, 'DD'), 0), IN_LOS_DAYS)
df_exp = df_exp.withColumn(
    "LOS_DAYS",
    F.when(
        F.col("LOS_DAYS").isNull(),
        F.when(
            F.col("HOSP_ADMSN_TIME").isNotNull() & F.col("HOSP_DISCH_TIME").isNotNull(),
            F.datediff(F.col("HOSP_DISCH_TIME"), F.col("HOSP_ADMSN_TIME"))
        ).otherwise(F.lit(0))
    ).otherwise(F.col("LOS_DAYS"))
)

# Select target columns
df_target = df_exp.select(
    F.col("PAT_ENC_CSN_ID"),
    F.col("PAT_ID"),
    F.col("CONTACT_DATE"),
    F.col("ENC_TYPE"),
    F.col("DEPARTMENT_ID"),
    F.col("DEPARTMENT_NAME"),
    F.col("VISIT_PROV_ID"),
    F.col("ATTENDING_PROV_ID"),
    F.col("ENC_CLOSED_YN"),
    F.col("HOSP_ADMSN_TIME"),
    F.col("HOSP_DISCH_TIME"),
    F.col("DISCH_DISP_C"),
    F.col("LOS_DAYS"),
    F.col("PRIMARY_DX_ID"),
    F.col("ACUITY_LEVEL_C"),
)

# Write to Snowflake
df_target.write \
    .format("net.snowflake.spark.snowflake") \
    .options(**sf_options) \
    .option("dbtable", "FACT_ENCOUNTER") \
    .mode("overwrite") \
    .save()

print("m_fact_encounter: completed successfully")
spark.stop()
