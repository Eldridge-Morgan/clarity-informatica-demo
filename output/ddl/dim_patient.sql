-- DDL for DIM_PATIENT (Snowflake)
-- Converted from Informatica PowerCenter target: DIM_PATIENT
-- Source mapping: m_dim_patient
-- NOTE: HIPAA-regulated - do not expose PHI in logs

CREATE TABLE IF NOT EXISTS DIM_PATIENT (
    PAT_ID            BIGINT        NOT NULL COMMENT 'Primary key',
    PAT_MRN_ID        VARCHAR(50)            COMMENT 'Medical record number',
    PAT_FIRST_NAME    VARCHAR(100)           COMMENT 'Patient first name',
    PAT_LAST_NAME     VARCHAR(100)           COMMENT 'Patient last name',
    FULL_NAME         VARCHAR(201)           COMMENT 'Concatenated first + last name',
    BIRTH_DATE        DATE                   COMMENT 'Date of birth',
    AGE               INTEGER                COMMENT 'Computed years since birth',
    GENDER            VARCHAR(20)            COMMENT 'Decoded from SEX_C',
    ETHNIC_GROUP_C    INTEGER                COMMENT 'Ethnic group code',
    RACE_C            INTEGER                COMMENT 'Race code',
    ZIP               VARCHAR(10)            COMMENT 'Postal code',
    STATE_C           INTEGER                COMMENT 'State code',
    DEATH_DATE        DATE                   COMMENT 'Date of death (null = active)',
    PCP_PROVIDER_NAME VARCHAR(200)           COMMENT 'PCP provider name from lookup',
    ADD_LINE_1        VARCHAR(200)           COMMENT 'Address line 1',
    CITY              VARCHAR(100)           COMMENT 'City',
    CREATED_AT        TIMESTAMP_NTZ(6)       COMMENT 'Record creation timestamp',
    CONSTRAINT PK_DIM_PATIENT PRIMARY KEY (PAT_ID)
);
