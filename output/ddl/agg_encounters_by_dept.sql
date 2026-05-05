-- DDL for AGG_ENCOUNTERS_BY_DEPT (Snowflake)
-- Converted from Informatica PowerCenter target: AGG_ENCOUNTERS_BY_DEPT
-- Source mapping: m_agg_encounters_by_dept

CREATE TABLE IF NOT EXISTS AGG_ENCOUNTERS_BY_DEPT (
    DEPARTMENT_ID    BIGINT        NOT NULL COMMENT 'Primary key',
    DEPARTMENT_NAME  VARCHAR(200)           COMMENT 'Department name',
    ENCOUNTER_COUNT  INTEGER                COMMENT 'Count of encounters',
    AVG_LOS_DAYS     DECIMAL(10, 2)         COMMENT 'Average length of stay in days',
    CONSTRAINT PK_AGG_ENCOUNTERS_BY_DEPT PRIMARY KEY (DEPARTMENT_ID)
);
