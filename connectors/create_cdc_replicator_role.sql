-- Create a least-privilege CDC replication role for Debezium connectors.
-- This role has REPLICATION + SELECT only on required tables; no superuser,
-- no DDL, no DML outside of SELECT. Enforce table.include.list in connector
-- config to limit which tables are captured.
--
-- Usage:
--   psql -d appdb -f connectors/create_cdc_replicator_role.sql
-- Then update connectors/sources.json to use table.include.list per source,
-- and set CONNECTOR_DATABASE_USER=cdc_replicator with a password file.

-- 1. Create the role with REPLICATION privilege (needed for logical decoding)
--    but NO superuser, NO CREATEDB, NO CREATEROLE.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'cdc_replicator') THEN
        CREATE ROLE cdc_replicator LOGIN REPLICATION;
    END IF;
END
$$;

-- 2. Set a password (must be provided via secrets manager / env at runtime)
--    The password is intentionally not set here; rotate via ALTER ROLE.
--    Example: ALTER ROLE cdc_replicator WITH PASSWORD 'strong-password';

-- 3. Grant connect on the database (replace 'appdb' with your database name)
--    GRANT CONNECT ON DATABASE appdb TO cdc_replicator;

-- 4. Grant usage on the schema
--    GRANT USAGE ON SCHEMA public TO cdc_replicator;

-- 5. Grant SELECT on each table to be replicated (enforce table.include.list)
--    GRANT SELECT ON public.orders TO cdc_replicator;
--    GRANT SELECT ON public.customers TO cdc_replicator;

-- 6. Make the role read-only by default (defense in depth)
--    ALTER ROLE cdc_replicator SET default_transaction_read_only = on;

-- 7. Grant REPLICATION privilege explicitly (already done in CREATE ROLE above)
--    but can also be granted separately:
--    GRANT REPLICATION TO cdc_replicator;
