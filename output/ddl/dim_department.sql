-- DDL for DIM_DEPARTMENT (Snowflake)
-- Converted from Informatica PowerCenter target: DIM_DEPARTMENT
-- Source mapping: m_dim_department

CREATE TABLE IF NOT EXISTS DIM_DEPARTMENT (
    DEPARTMENT_ID     BIGINT        NOT NULL COMMENT 'Primary key',
    DEPARTMENT_NAME   VARCHAR(200)           COMMENT 'Department name',
    DEPT_LABEL        VARCHAR(255)           COMMENT 'Abbreviation + Name derived label',
    SPECIALTY_C       INTEGER                COMMENT 'Specialty code',
    CENTER_C          INTEGER                COMMENT 'Center code',
    REV_LOC_ID        BIGINT                 COMMENT 'Revenue location ID',
    SERV_AREA_ID      BIGINT                 COMMENT 'Service area ID',
    DEPT_ABBREVIATION VARCHAR(50)            COMMENT 'Department abbreviation',
    CONSTRAINT PK_DIM_DEPARTMENT PRIMARY KEY (DEPARTMENT_ID)
);
