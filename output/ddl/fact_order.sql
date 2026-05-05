-- DDL for FACT_ORDER (Snowflake)
-- Converted from Informatica PowerCenter target: FACT_ORDER
-- Source mapping: m_fact_order

CREATE TABLE IF NOT EXISTS FACT_ORDER (
    ORDER_PROC_ID       BIGINT        NOT NULL COMMENT 'Primary key',
    PAT_ENC_CSN_ID      BIGINT                 COMMENT 'Foreign key to FACT_ENCOUNTER',
    PAT_ID              BIGINT                 COMMENT 'Foreign key to DIM_PATIENT',
    ORDER_TYPE_C        INTEGER                COMMENT 'Order type code',
    PROC_ID             BIGINT                 COMMENT 'Procedure ID',
    PROC_NAME           VARCHAR(200)           COMMENT 'Procedure name',
    ORDER_STATUS_C      INTEGER                COMMENT 'Order status code',
    ORDER_TIME          TIMESTAMP_NTZ          COMMENT 'Order datetime',
    RESULT_TIME         TIMESTAMP_NTZ          COMMENT 'Result datetime',
    ORDERING_PROV_ID    BIGINT                 COMMENT 'Ordering provider ID',
    ORDERING_PROV_NAME  VARCHAR(200)           COMMENT 'Ordering provider name from lookup',
    CONSTRAINT PK_FACT_ORDER PRIMARY KEY (ORDER_PROC_ID)
);
