-- What the session of a new connection is: its database, the server's version,
-- whether the server ends what Grind gives up, and whether the current schema is
-- Grind's or Grind's does not exist yet.
SELECT
  oid::int4 AS database_oid,
  current_setting('server_version_num')::int4 AS version,
  current_setting('client_connection_check_interval') <> '0' AS guarded,
  COALESCE(current_schema()::text, '') AS current,
  COALESCE(
    current_schema()::text = $1::text,
    NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname::text = $1::text)
  ) AS placed
FROM pg_database WHERE datname = current_database()
