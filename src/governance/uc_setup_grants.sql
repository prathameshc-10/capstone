-- ============================================================================
-- M-65, M-66, M-144, M-148: External Volume & Least-Privilege Grants
-- ============================================================================

-- 1. Governed External Volume & Operations Schema
CREATE EXTERNAL VOLUME IF NOT EXISTS maven_dev.bronze.landing_raw
LOCATION 'abfss://capstone@adlscap.dfs.core.windows.net/landing/dev/raw/'
COMMENT 'Governed external landing volume over ADLS capstone raw files';

CREATE SCHEMA IF NOT EXISTS maven_dev.operations
COMMENT 'Governed operations schema for security UDFs, entitlements, DQ & monitoring';

-- 2. Catalog-Level Access (USE CATALOG only — no broad catalog SELECT)
GRANT USE CATALOG ON CATALOG maven_dev TO `data_engineers`;
GRANT USE CATALOG ON CATALOG maven_dev TO `executives`;
GRANT USE CATALOG ON CATALOG maven_dev TO `data_analysts`;
GRANT USE CATALOG ON CATALOG maven_dev TO `regional_managers_north`;
GRANT USE CATALOG ON CATALOG maven_dev TO `regional_managers_south`;
GRANT USE CATALOG ON CATALOG maven_dev TO `pii_authorized`;

-- Revoke blanket catalog privileges from 'account users' so M-66 (Gold-only read)
-- and M-67/M-70 (default-deny for unassigned users) hold strictly
REVOKE ALL PRIVILEGES ON CATALOG maven_dev FROM `account users`;

-- 3. Engineers: Full DEV engineering access across all schemas + External Volume
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE FUNCTION ON SCHEMA maven_dev.bronze     TO `data_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE FUNCTION ON SCHEMA maven_dev.silver     TO `data_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE FUNCTION ON SCHEMA maven_dev.gold       TO `data_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE FUNCTION ON SCHEMA maven_dev.semantic   TO `data_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE FUNCTION ON SCHEMA maven_dev.operations TO `data_engineers`;
GRANT READ VOLUME ON VOLUME maven_dev.bronze.landing_raw                                       TO `data_engineers`;

-- 4. Business Personas: Read-Only on GOLD & SEMANTIC ONLY (Zero access to Bronze / Silver)
GRANT USE SCHEMA, SELECT ON SCHEMA maven_dev.gold     TO `executives`;
GRANT USE SCHEMA, SELECT ON SCHEMA maven_dev.gold     TO `data_analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA maven_dev.gold     TO `regional_managers_north`;
GRANT USE SCHEMA, SELECT ON SCHEMA maven_dev.gold     TO `regional_managers_south`;
GRANT USE SCHEMA, SELECT ON SCHEMA maven_dev.gold     TO `pii_authorized`;

GRANT USE SCHEMA, SELECT ON SCHEMA maven_dev.semantic TO `executives`;
GRANT USE SCHEMA, SELECT ON SCHEMA maven_dev.semantic TO `data_analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA maven_dev.semantic TO `regional_managers_north`;
GRANT USE SCHEMA, SELECT ON SCHEMA maven_dev.semantic TO `regional_managers_south`;
GRANT USE SCHEMA, SELECT ON SCHEMA maven_dev.semantic TO `pii_authorized`;

-- Allow calling security UDFs and reading region entitlements in operations
GRANT USE SCHEMA, EXECUTE ON SCHEMA maven_dev.operations TO `executives`;
GRANT USE SCHEMA, EXECUTE ON SCHEMA maven_dev.operations TO `data_analysts`;
GRANT USE SCHEMA, EXECUTE ON SCHEMA maven_dev.operations TO `regional_managers_north`;
GRANT USE SCHEMA, EXECUTE ON SCHEMA maven_dev.operations TO `regional_managers_south`;
GRANT USE SCHEMA, EXECUTE ON SCHEMA maven_dev.operations TO `pii_authorized`;

GRANT SELECT ON TABLE maven_dev.operations.user_region_entitlements TO `executives`;
GRANT SELECT ON TABLE maven_dev.operations.user_region_entitlements TO `data_analysts`;
GRANT SELECT ON TABLE maven_dev.operations.user_region_entitlements TO `regional_managers_north`;
GRANT SELECT ON TABLE maven_dev.operations.user_region_entitlements TO `regional_managers_south`;
GRANT SELECT ON TABLE maven_dev.operations.user_region_entitlements TO `pii_authorized`;

-- 5. Verify Grants
SHOW GRANTS ON CATALOG maven_dev;
SHOW GRANTS ON SCHEMA maven_dev.bronze;
SHOW GRANTS ON SCHEMA maven_dev.silver;
SHOW GRANTS ON SCHEMA maven_dev.gold;
SHOW GRANTS ON SCHEMA maven_dev.semantic;
SHOW GRANTS ON VOLUME maven_dev.bronze.landing_raw;