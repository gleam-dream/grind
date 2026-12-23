import exception
import grind/internal/postgres

/// Runs `test_body` with a migrated installation on default settings, and
/// closes its pool afterwards. A test that tunes the settings or closes the
/// pool midway starts its own.
pub fn with_database(
  database_url: String,
  test_body: fn(postgres.Database) -> a,
) -> a {
  let assert Ok(settings) = postgres.settings(database_url) |> postgres.validate
  let assert Ok(database) = postgres.start(settings)
  use <- exception.defer(fn() { postgres.close(database) })
  let assert Ok(Nil) = postgres.migrate(database)
  test_body(database)
}
