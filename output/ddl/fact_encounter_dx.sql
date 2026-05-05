-- DDL for FACT_ENCOUNTER_DX (Snowflake)
-- Converted from Informatica PowerCenter target: FACT_ENCOUNTER_DX
-- Source mapping: m_fact_encounter_dx

CREATE TABLE IF NOT EXISTS FACT_ENCOUNTER_DX (
    PAT_ENC_CSN_ID   BIGINT       NOT NULL COMMENT 'Encounter serial number',
    PAT_ID           BIGINT                COMMENT 'Patient ID',
    CONTACT_DATE     DATE                  COMMENT 'Encounter contact date',
    LINE             INTEGER      NOT NULL COMMENT 'Diagnosis line number',
    DX_ID            BIGINT                COMMENT 'Foreign key to DIM_DIAGNOSIS',
    DX_NAME          VARCHAR(200)          COMMENT 'Diagnosis name',
    ICD10_CODE       VARCHAR(20)           COMMENT 'ICD-10 code',
    ICD9_CODE        VARCHAR(20)           COMMENT 'ICD-9 code',
    PRIMARY_DX_YN    VARCHAR(1)            COMMENT 'Primary diagnosis flag',
    ADMIT_DX_YN      VARCHAR(1)            COMMENT 'Admit diagnosis flag'
);
