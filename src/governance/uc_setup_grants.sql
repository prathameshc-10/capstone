-- 1. Register your existing ADLS raw folder as an External Volume
CREATE EXTERNAL VOLUME IF NOT EXISTS maven_dev.bronze.landing_raw
LOCATION 'abfss://capstone@adlscap.dfs.core.windows.net/landing/dev/raw/'
COMMENT 'Governed external landing volume over ADLS capstone raw files';

-- 2. Apply least-privilege Volume grants (strictly engineers; zero access for analysts)
GRANT USE CATALOG ON CATALOG maven_dev TO `maven_engineers`;
GRANT USE SCHEMA ON SCHEMA maven_dev.bronze TO `maven_engineers`;
GRANT READ VOLUME ON VOLUME maven_dev.bronze.landing_raw TO `maven_engineers`;