//// The database setup every bench test shares.

import exception
import grind/internal/job
import grind/internal/postgres
import grind_bench
import pog

@external(erlang, "bench_test_env", "database_url")
pub fn database_url() -> Result(String, Nil)

/// A database of its own for the tests that alter `grind_jobs`.
@external(erlang, "bench_test_env", "schema_drift_url")
pub fn schema_drift_url() -> Result(String, Nil)

/// Records that a test reached its last assertion; `scripts/bench-smoke.sh`
/// fails when a name it expects is missing.
@external(erlang, "bench_test_env", "mark")
pub fn mark(name: String) -> Nil

/// Runs `test_body` with a migrated Grind database in a fresh schema and an
/// empty ledger, or skips it when `url` is not configured. The pool is closed
/// and the schema dropped afterwards, so repeated runs neither exhaust the
/// cluster's connections nor accumulate `bench_jobs_*` schemas.
pub fn with_harness(
  url: Result(String, Nil),
  test_body: fn(postgres.Database, pog.Connection) -> Nil,
) -> Nil {
  case url {
    Error(Nil) -> Nil
    Ok(url) -> {
      let config =
        grind_bench.default_config(url) |> grind_bench.with_grind_pool_size(2)
      let assert Ok(ledger) = grind_bench.start_ledger_pool(config)
      let assert Ok(Nil) = grind_bench.drop_stale_bench_schemas(ledger)
      let assert Ok(settings) =
        grind_bench.grind_settings(config) |> postgres.validate
      let assert Ok(database) = postgres.start(settings)
      use <- exception.defer(fn() {
        let _ = postgres.close(database)
        let assert Ok(Nil) =
          grind_bench.drop_schema(ledger, schema_of(database))
        Nil
      })
      let assert Ok(Nil) = postgres.migrate(database)
      let assert Ok(Nil) = grind_bench.reset_ledger(ledger)
      test_body(database, ledger)
    }
  }
}

/// The fresh schema `with_harness` installed Grind into.
pub fn schema_of(database: postgres.Database) -> String {
  job.installation_schema(postgres.installation(database))
}
