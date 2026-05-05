"""
Tests for all converted PySpark jobs from Informatica PowerCenter migration.
Validates code structure (no live DB required).
"""
import os
import ast
import importlib.util
import pytest


JOBS_DIR = os.path.join(os.path.dirname(__file__), "..", "jobs")

EXPECTED_JOBS = [
    "m_dim_department",
    "m_dim_diagnosis",
    "m_dim_provider",
    "m_dim_patient",
    "m_fact_encounter",
    "m_fact_encounter_dx",
    "m_fact_adt_event",
    "m_fact_order",
    "m_fact_readmission",
    "m_agg_encounters_by_dept",
]


def get_job_source(job_name):
    """Return source code of a job file."""
    path = os.path.join(JOBS_DIR, f"{job_name}.py")
    with open(path, "r") as f:
        return f.read()


def get_job_path(job_name):
    """Return path to a job file."""
    return os.path.join(JOBS_DIR, f"{job_name}.py")


class TestJobFilesExist:
    """Verify all expected job files are present."""

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_job_file_exists(self, job_name):
        path = get_job_path(job_name)
        assert os.path.isfile(path), f"Missing job file: {path}"

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_job_file_is_valid_python(self, job_name):
        source = get_job_source(job_name)
        try:
            ast.parse(source)
        except SyntaxError as e:
            pytest.fail(f"{job_name}.py has syntax error: {e}")


class TestSnowflakeConnector:
    """Verify jobs use Snowflake connector, not write.jdbc for target."""

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_uses_snowflake_format(self, job_name):
        source = get_job_source(job_name)
        assert "net.snowflake.spark.snowflake" in source, (
            f"{job_name}.py does not use net.snowflake.spark.snowflake connector"
        )

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_does_not_use_write_jdbc_for_target(self, job_name):
        source = get_job_source(job_name)
        # write.jdbc is allowed for reading but should NOT be used for the target write
        # The target write must use .format("net.snowflake.spark.snowflake")
        # Check that there's no .write.jdbc( pattern
        assert ".write.jdbc(" not in source, (
            f"{job_name}.py uses .write.jdbc() for target - must use Snowflake connector"
        )

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_uses_mode_overwrite(self, job_name):
        source = get_job_source(job_name)
        assert 'mode("overwrite")' in source or ".mode('overwrite')" in source, (
            f"{job_name}.py does not use mode('overwrite') for idempotency"
        )


class TestMySQLSource:
    """Verify jobs read from MySQL source using JDBC."""

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_uses_mysql_jdbc_driver(self, job_name):
        source = get_job_source(job_name)
        assert "com.mysql.cj.jdbc.Driver" in source, (
            f"{job_name}.py does not use MySQL JDBC driver"
        )

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_uses_read_jdbc(self, job_name):
        source = get_job_source(job_name)
        assert "spark.read.jdbc(" in source or ".read.jdbc(" in source, (
            f"{job_name}.py does not use .read.jdbc() for source reads"
        )


class TestNoCreds:
    """Verify no credentials are hardcoded."""

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_no_hardcoded_passwords(self, job_name):
        source = get_job_source(job_name)
        # Verify all credential references use os.environ, not literal values.
        # We check that for every line containing 'password' (case-insensitive),
        # it either uses os.environ or is a key name (not a literal value assignment).
        lines = source.split("\n")
        for line in lines:
            stripped = line.strip()
            if stripped.startswith("#"):
                continue
            lower = stripped.lower()
            if "password" not in lower:
                continue
            # Allow: key names in dicts, env var lookups
            allowed = (
                "os.environ" in stripped
                or '"password"' in stripped   # dict key
                or "'password'" in stripped   # dict key
                or "sfpassword" in lower       # snowflake option key
                or "mysql_password" in stripped.upper()
                or "snowflake_password" in stripped.upper()
            )
            assert allowed, (
                f"{job_name}.py may have hardcoded password on line: {stripped}"
            )

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_uses_env_vars_for_mysql(self, job_name):
        source = get_job_source(job_name)
        assert "MYSQL_HOST" in source, f"{job_name}.py missing MYSQL_HOST env var"
        assert "MYSQL_USER" in source, f"{job_name}.py missing MYSQL_USER env var"
        assert "MYSQL_PASSWORD" in source, f"{job_name}.py missing MYSQL_PASSWORD env var"

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_uses_env_vars_for_snowflake(self, job_name):
        source = get_job_source(job_name)
        assert "SNOWFLAKE_ACCOUNT" in source, f"{job_name}.py missing SNOWFLAKE_ACCOUNT env var"
        assert "SNOWFLAKE_USER" in source, f"{job_name}.py missing SNOWFLAKE_USER env var"
        assert "SNOWFLAKE_PASSWORD" in source, f"{job_name}.py missing SNOWFLAKE_PASSWORD env var"
        assert "SNOWFLAKE_DATABASE" in source, f"{job_name}.py missing SNOWFLAKE_DATABASE env var"
        assert "SNOWFLAKE_WAREHOUSE" in source, f"{job_name}.py missing SNOWFLAKE_WAREHOUSE env var"


class TestNoPatientDataLogging:
    """Verify no patient data is logged (HIPAA compliance)."""

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_no_show_calls(self, job_name):
        source = get_job_source(job_name)
        # .show() would print data to stdout - prohibited for HIPAA
        assert ".show(" not in source and ".show()" not in source, (
            f"{job_name}.py calls .show() which may expose patient data"
        )

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_no_collect_print(self, job_name):
        source = get_job_source(job_name)
        # Should not print collected data
        lines = source.split("\n")
        for line in lines:
            stripped = line.strip()
            if stripped.startswith("#"):
                continue
            if "print" in stripped and ".collect()" in stripped:
                pytest.fail(
                    f"{job_name}.py may be printing collected data: {stripped}"
                )


class TestTransformations:
    """Verify specific business logic transformations are present."""

    def test_dim_department_derives_dept_label(self):
        source = get_job_source("m_dim_department")
        assert "DEPT_LABEL" in source, "m_dim_department.py missing DEPT_LABEL derivation"
        assert "F.when(" in source, "m_dim_department.py missing IIF→when transformation"

    def test_dim_patient_derives_full_name(self):
        source = get_job_source("m_dim_patient")
        assert "FULL_NAME" in source, "m_dim_patient.py missing FULL_NAME derivation"
        assert "F.concat(" in source, "m_dim_patient.py missing concat for FULL_NAME"

    def test_dim_patient_derives_gender(self):
        source = get_job_source("m_dim_patient")
        assert "GENDER" in source, "m_dim_patient.py missing GENDER derivation"
        assert "Female" in source, "m_dim_patient.py missing DECODE→Female"
        assert "Male" in source, "m_dim_patient.py missing DECODE→Male"

    def test_dim_patient_derives_age(self):
        source = get_job_source("m_dim_patient")
        assert "AGE" in source, "m_dim_patient.py missing AGE derivation"

    def test_dim_patient_filters_active(self):
        source = get_job_source("m_dim_patient")
        assert "DEATH_DATE" in source, "m_dim_patient.py missing DEATH_DATE filter"
        assert ".filter(" in source, "m_dim_patient.py missing filter transformation"

    def test_fact_encounter_filters_completed(self):
        source = get_job_source("m_fact_encounter")
        assert "APPT_STATUS_C" in source, "m_fact_encounter.py missing APPT_STATUS_C filter"
        assert ".filter(" in source, "m_fact_encounter.py missing filter transformation"

    def test_fact_encounter_derives_enc_type(self):
        source = get_job_source("m_fact_encounter")
        assert "ENC_TYPE" in source, "m_fact_encounter.py missing ENC_TYPE derivation"
        assert "Office Visit" in source, "m_fact_encounter.py missing DECODE→Office Visit"

    def test_fact_encounter_computes_los(self):
        source = get_job_source("m_fact_encounter")
        assert "LOS_DAYS" in source, "m_fact_encounter.py missing LOS_DAYS computation"
        assert "datediff" in source or "DATEDIFF" in source, (
            "m_fact_encounter.py missing datediff for LOS computation"
        )

    def test_fact_encounter_has_dept_lookup(self):
        source = get_job_source("m_fact_encounter")
        assert "CLARITY_DEP" in source, "m_fact_encounter.py missing CLARITY_DEP lookup"
        assert "DEPARTMENT_NAME" in source, "m_fact_encounter.py missing DEPARTMENT_NAME from lookup"

    def test_fact_readmission_filters_readmit(self):
        source = get_job_source("m_fact_readmission")
        assert "READMIT_FLAG" in source, "m_fact_readmission.py missing READMIT_FLAG filter"
        assert ".filter(" in source, "m_fact_readmission.py missing filter transformation"

    def test_fact_readmission_joins_pat_enc(self):
        source = get_job_source("m_fact_readmission")
        assert "PAT_ENC" in source, "m_fact_readmission.py missing PAT_ENC join"
        assert ".join(" in source, "m_fact_readmission.py missing join transformation"

    def test_fact_order_has_provider_lookup(self):
        source = get_job_source("m_fact_order")
        assert "CLARITY_SER" in source, "m_fact_order.py missing CLARITY_SER lookup"
        assert "ORDERING_PROV_NAME" in source, "m_fact_order.py missing ORDERING_PROV_NAME from lookup"

    def test_fact_encounter_dx_joins_tables(self):
        source = get_job_source("m_fact_encounter_dx")
        assert "HSP_ACCT_DX_LIST" in source, "m_fact_encounter_dx.py missing HSP_ACCT_DX_LIST join"
        assert "CLARITY_EDG" in source, "m_fact_encounter_dx.py missing CLARITY_EDG lookup"

    def test_agg_encounters_uses_groupby(self):
        source = get_job_source("m_agg_encounters_by_dept")
        assert ".groupBy(" in source, "m_agg_encounters_by_dept.py missing groupBy aggregation"
        assert "ENCOUNTER_COUNT" in source, "m_agg_encounters_by_dept.py missing ENCOUNTER_COUNT"
        assert "AVG_LOS_DAYS" in source, "m_agg_encounters_by_dept.py missing AVG_LOS_DAYS"


class TestSparkSession:
    """Verify SparkSession is correctly created."""

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_creates_spark_session(self, job_name):
        source = get_job_source(job_name)
        assert "SparkSession" in source, f"{job_name}.py missing SparkSession"
        assert "getOrCreate()" in source, f"{job_name}.py missing getOrCreate()"

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_imports_pyspark_functions(self, job_name):
        source = get_job_source(job_name)
        assert "from pyspark.sql import functions as F" in source, (
            f"{job_name}.py missing pyspark.sql functions import"
        )

    @pytest.mark.parametrize("job_name", EXPECTED_JOBS)
    def test_uses_os_environ(self, job_name):
        source = get_job_source(job_name)
        assert "import os" in source, f"{job_name}.py missing 'import os'"
        assert "os.environ" in source, f"{job_name}.py missing os.environ usage"


class TestDDLFiles:
    """Verify DDL files exist for each target table."""

    EXPECTED_DDL = [
        "dim_department",
        "dim_diagnosis",
        "dim_provider",
        "dim_patient",
        "fact_encounter",
        "fact_encounter_dx",
        "fact_adt_event",
        "fact_order",
        "fact_readmission",
        "agg_encounters_by_dept",
    ]

    DDL_DIR = os.path.join(os.path.dirname(__file__), "..", "ddl")

    @pytest.mark.parametrize("table_name", EXPECTED_DDL)
    def test_ddl_file_exists(self, table_name):
        path = os.path.join(self.DDL_DIR, f"{table_name}.sql")
        assert os.path.isfile(path), f"Missing DDL file: {path}"

    @pytest.mark.parametrize("table_name", EXPECTED_DDL)
    def test_ddl_has_create_table(self, table_name):
        path = os.path.join(self.DDL_DIR, f"{table_name}.sql")
        with open(path) as f:
            content = f.read()
        assert "CREATE TABLE" in content.upper(), (
            f"{table_name}.sql missing CREATE TABLE statement"
        )
