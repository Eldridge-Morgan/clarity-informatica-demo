-- DDL for FACT_READMISSION (Snowflake)
-- Converted from Informatica PowerCenter target: FACT_READMISSION
-- Source mapping: m_fact_readmission

CREATE TABLE IF NOT EXISTS FACT_READMISSION (
    PAT_ENC_CSN_ID       BIGINT  NOT NULL COMMENT 'Primary key - encounter serial number',
    PAT_ID               BIGINT           COMMENT 'Foreign key to DIM_PATIENT',
    DEPARTMENT_ID        BIGINT           COMMENT 'Foreign key to DIM_DEPARTMENT',
    READMIT_FLAG         INTEGER          COMMENT 'Readmission flag (1 = readmission)',
    READMIT_DAYS         INTEGER          COMMENT 'Days until readmission',
    INDEX_ADMISSION_DATE DATE             COMMENT 'Original admission date',
    READMIT_DATE         DATE             COMMENT 'Readmission date',
    DISCH_DISP_C         INTEGER          COMMENT 'Discharge disposition code',
    CONSTRAINT PK_FACT_READMISSION PRIMARY KEY (PAT_ENC_CSN_ID)
);
