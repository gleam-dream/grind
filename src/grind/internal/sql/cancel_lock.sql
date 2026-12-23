SELECT queue, worker_id, worker_version, state, attempt_owner IS NULL AS "answered!" FROM grind_jobs WHERE id = $1 FOR NO KEY UPDATE
