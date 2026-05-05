-- DDL for FACT_ADT_EVENT (Snowflake)
-- Converted from Informatica PowerCenter target: FACT_ADT_EVENT
-- Source mapping: m_fact_adt_event

CREATE TABLE IF NOT EXISTS FACT_ADT_EVENT (
    EVENT_ID          BIGINT        NOT NULL COMMENT 'Primary key',
    PAT_ENC_CSN_ID    BIGINT                 COMMENT 'Foreign key to FACT_ENCOUNTER',
    EFFECTIVE_TIME    TIMESTAMP_NTZ          COMMENT 'Event effective datetime',
    EVENT_TYPE_C      INTEGER                COMMENT 'ADT event type code',
    DEPARTMENT_ID     BIGINT                 COMMENT 'Foreign key to DIM_DEPARTMENT',
    DEPARTMENT_NAME   VARCHAR(200)           COMMENT 'Department name from lookup',
    BED_ID            BIGINT                 COMMENT 'Bed identifier',
    ROOM_ID           BIGINT                 COMMENT 'Room identifier',
    XFER_IN_EVENT_ID  BIGINT                 COMMENT 'Transfer-in event reference',
    CONSTRAINT PK_FACT_ADT_EVENT PRIMARY KEY (EVENT_ID)
);
