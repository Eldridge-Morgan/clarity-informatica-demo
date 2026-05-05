-- DDL for DIM_PROVIDER (Snowflake)
-- Converted from Informatica PowerCenter target: DIM_PROVIDER
-- Source mapping: m_dim_provider

CREATE TABLE IF NOT EXISTS DIM_PROVIDER (
    PROV_ID           BIGINT       NOT NULL COMMENT 'Primary key',
    PROV_NAME         VARCHAR(200)          COMMENT 'Provider name',
    PROV_TYPE_C       INTEGER               COMMENT 'Provider type code',
    SPECIALTY_C       INTEGER               COMMENT 'Specialty code',
    NPI               VARCHAR(20)           COMMENT 'National Provider Identifier',
    ACTIVE_STATUS     VARCHAR(10)           COMMENT 'Active status flag',
    STAFF_RESOURCE_YN VARCHAR(1)            COMMENT 'Staff resource Y/N flag',
    CONSTRAINT PK_DIM_PROVIDER PRIMARY KEY (PROV_ID)
);
