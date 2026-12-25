-- Run with psql against the maintenance database, for example:
-- psql -X -v ON_ERROR_STOP=1 -d postgres -f postgres/00_create_database.sql
-- \gexec is a psql command. CREATE DATABASE cannot run inside a transaction.
SELECT 'CREATE DATABASE shopstream'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'shopstream')
\gexec
