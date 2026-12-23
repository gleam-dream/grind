import pog

/// Installs a row trigger that runs `body` (PL/pgSQL statements) before the
/// row is returned, and gives back the function that removes it. Removing it
/// twice is harmless. `when` is the event, such as `"BEFORE UPDATE"`.
pub fn install_trigger(
  connection: pog.Connection,
  name: String,
  when event: String,
  on table: String,
  run body: String,
) -> fn() -> Nil {
  install(connection, name, "TRIGGER", event <> " ON " <> table, table, body)
}

/// Installs a trigger that holds the COMMIT of a transaction which wrote a row
/// matching `condition` for 30 seconds, long enough to kill its backend there.
pub fn stall_commit(
  connection: pog.Connection,
  name: String,
  after event: String,
  on table: String,
  matching condition: String,
) -> fn() -> Nil {
  install(
    connection,
    name,
    "CONSTRAINT TRIGGER",
    "AFTER " <> event <> " ON " <> table <> " DEFERRABLE INITIALLY DEFERRED",
    table,
    "IF " <> condition <> " THEN PERFORM pg_sleep(30); END IF;",
  )
}

fn install(
  connection: pog.Connection,
  name: String,
  kind: String,
  event: String,
  table: String,
  body: String,
) -> fn() -> Nil {
  let run = fn(sql) {
    let assert Ok(_) = pog.query(sql) |> pog.execute(on: connection)
    Nil
  }
  run(
    "CREATE FUNCTION "
    <> name
    <> "() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
    <> body
    <> " RETURN NEW; END $$",
  )
  run(
    "CREATE "
    <> kind
    <> " "
    <> name
    <> " "
    <> event
    <> " FOR EACH ROW EXECUTE FUNCTION "
    <> name
    <> "()",
  )
  fn() {
    let _ =
      pog.query("DROP TRIGGER IF EXISTS " <> name <> " ON " <> table)
      |> pog.execute(on: connection)
    let _ =
      pog.query("DROP FUNCTION IF EXISTS " <> name <> "()")
      |> pog.execute(on: connection)
    Nil
  }
}
