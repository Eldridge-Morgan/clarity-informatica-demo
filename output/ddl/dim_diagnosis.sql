-- DDL for DIM_DIAGNOSIS (Snowflake)
-- Converted from Informatica PowerCenter target: DIM_DIAGNOSIS
-- Source mapping: m_dim_diagnosis

CREATE TABLE IF NOT EXISTS DIM_DIAGNOSIS (
    DX_ID          BIGINT        NOT NULL COMMENT 'Primary key',
    DX_NAME        VARCHAR(200)           COMMENT 'Diagnosis name',
    ICD10_CODE     VARCHAR(20)            COMMENT 'ICD-10 code',
    ICD9_CODE      VARCHAR(20)            COMMENT 'ICD-9 code',
    REF_BILL_CODE  VARCHAR(50)            COMMENT 'Reference billing code',
    CONSTRAINT PK_DIM_DIAGNOSIS PRIMARY KEY (DX_ID)
);
