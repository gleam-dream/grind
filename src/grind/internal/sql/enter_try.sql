-- PostgreSQL starts to count when the limit goes from 0 to a value, and ignores a
-- change of a limit that already counts: so a longer limit of the host is
-- first switched off. A shorter one counts since BEGIN and stays.
SELECT
  set_config('search_path', $1, true) AS search_path,
  CASE WHEN host.limit_ms BETWEEN 1 AND $2::int THEN 'kept'
  ELSE set_config('transaction_timeout',
    left(set_config('transaction_timeout', '0', true), 0) || $2::int, true)
  END AS transaction_timeout
FROM (
  SELECT extract(epoch FROM current_setting('transaction_timeout')::interval) * 1000 AS limit_ms
) AS host;
