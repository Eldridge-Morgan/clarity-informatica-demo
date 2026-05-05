-- DDL for FACT_ENCOUNTER (Snowflake)
-- Converted from Informatica PowerCenter target: FACT_ENCOUNTER
-- Source mapping: m_fact_encounter

CREATE TABLE IF NOT EXISTS FACT_ENCOUNTER (
    PAT_ENC_CSN_ID    BIGINT        NOT NULL COMMENT 'Primary key - encounter serial number',
    PAT_ID            BIGINT                 COMMENT 'Foreign key to DIM_PATIENT',
    CONTACT_DATE      DATE                   COMMENT 'Encounter contact date',
    ENC_TYPE          VARCHAR(50)            COMMENT 'Decoded encounter type',
    DEPARTMENT_ID     BIGINT                 COMMENT 'Foreign key to DIM_DEPARTMENT',
    DEPARTMENT_NAME   VARCHAR(200)           COMMENT 'Department name from lookup',
    VISIT_PROV_ID     BIGINT                 COMMENT 'Visit provider ID',
    ATTENDING_PROV_ID BIGINT                 COMMENT 'Attending provider ID',
    ENC_CLOSED_YN     VARCHAR(1)             COMMENT 'Encounter closed flag',
    HOSP_ADMSN_TIME   TIMESTAMP_NTZ          COMMENT 'Hospital admission datetime',
    HOSP_DISCH_TIME   TIMESTAMP_NTZ          COMMENT 'Hospital discharge datetime',
    DISCH_DISP_C      INTEGER                COMMENT 'Discharge disposition code',
    LOS_DAYS          INTEGER                COMMENT 'Length of stay in days',
    PRIMARY_DX_ID     BIGINT                 COMMENT 'Primary diagnosis ID',
    ACUITY_LEVEL_C    INTEGER                COMMENT 'Acuity level code',
    CONSTRAINT PK_FACT_ENCOUNTER PRIMARY KEY (PAT_ENC_CSN_ID)
);
