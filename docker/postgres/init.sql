-- Schemas for service isolation (one Postgres instance, separate schemas)
CREATE SCHEMA IF NOT EXISTS orchestrator;
CREATE SCHEMA IF NOT EXISTS generator;
CREATE SCHEMA IF NOT EXISTS audit;

-- Grant the application user access to all schemas
GRANT ALL PRIVILEGES ON SCHEMA orchestrator TO gfs;
GRANT ALL PRIVILEGES ON SCHEMA generator TO gfs;
GRANT ALL PRIVILEGES ON SCHEMA audit TO gfs;

-- Set default privileges so future tables are accessible
ALTER DEFAULT PRIVILEGES IN SCHEMA orchestrator GRANT ALL ON TABLES TO gfs;
ALTER DEFAULT PRIVILEGES IN SCHEMA generator GRANT ALL ON TABLES TO gfs;
ALTER DEFAULT PRIVILEGES IN SCHEMA audit GRANT ALL ON TABLES TO gfs;

-- Debezium CDC requires a publication on the outbox table.
-- The table doesn't exist yet (JPA creates it), so we create the publication
-- for all tables in the orchestrator schema. Debezium will filter to the outbox table.
-- This is created after the schema so the publication is ready when Debezium connects.
