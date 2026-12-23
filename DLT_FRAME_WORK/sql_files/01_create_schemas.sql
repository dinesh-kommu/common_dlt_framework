-- 01_create_schemas.sql
-- Schemas used by the framework. Safe to run again.

CREATE SCHEMA IF NOT EXISTS syk_dev.control;      -- control table + audit table
CREATE SCHEMA IF NOT EXISTS syk_dev.bronze;       -- bronze_<silver table>
CREATE SCHEMA IF NOT EXISTS syk_dev.quarantine;   -- bronze_<silver table>_quarantine (rows removed by drop rules)
CREATE SCHEMA IF NOT EXISTS syk_dev.silver;       -- silver tables
