import exception
import gleam/erlang/process
import gleam/int
import gleam/option.{Some}
import gleeunit/should
import grind/internal/attempt
import grind/internal/job
import grind/internal/postgres
import grind/internal/registry
import grind/job as public_job
import grind/support/database.{with_database}
import grind/support/env.{queue_database_url, with_url}
import grind/support/observers.{detach}
import grind/support/submissions.{int_string_worker}
import grind/telemetry
import sinal

/// `release_unstarted_claim` refunds a claim whose temporary worker child
/// never started (before `execute_claim`/`acknowledge_claim` ever run).
/// `restored_state` is the same state the row held before this claim.
pub fn postgres_released_observation_emission_test() {
  use database_url <- with_url(queue_database_url())
  use database <- with_database(database_url)
  let definition =
    int_string_worker("released.emission", fn(value) {
      Ok(int.to_string(value))
    })
  let assert Ok(workers) = registry.new("released-emission")
  let assert Ok(workers) = registry.register(workers, definition)
  let assert Ok(handle) =
    postgres.submit(database, "released-emission", definition, 1)

  let signal = process.new_subject()
  let attachment =
    sinal.observe(telemetry.released(), fn(measurements, metadata) {
      process.send(signal, #(measurements, metadata))
    })
  use <- exception.defer(fn() { detach(attachment) })

  let assert Ok(Some(claimed)) =
    attempt.claim_one(
      database,
      "released-emission",
      workers,
      "released-emission-owner",
      30_000,
    )
  let #(claimed_id, attempt_id, epoch) = attempt.claim_identity(claimed)
  attempt.release_unstarted(
    database,
    "released-emission",
    "released-emission-owner",
    claimed,
  )
  |> should.equal(Ok(True))

  let assert Ok(#(measurements, metadata)) =
    process.receive(signal, within: 5000)
  measurements.count |> should.equal(1)
  metadata.ref.job_id |> should.equal(claimed_id)
  metadata.ref.job_id |> should.equal(job.id_value(handle))
  metadata.attempt.attempt_id |> should.equal(attempt_id)
  metadata.attempt.epoch |> should.equal(epoch)
  metadata.attempt.attempt |> should.equal(1)
  metadata.restored_state |> should.equal(public_job.Queued)
  postgres.state(database, handle) |> should.equal(Ok(job.Queued))
}

/// `release_unstarted_claim` returning `Ok(False)` (the attempt fence no
/// longer matches — here, because the claim was already acknowledged) must
/// never emit — proven by a genuine release through the exact same producer
/// arriving as the very next `released` observation.
pub fn postgres_released_observation_absent_when_not_unstarted_test() {
  use database_url <- with_url(queue_database_url())
  use database <- with_database(database_url)
  let definition =
    int_string_worker("released.absent", fn(value) { Ok(int.to_string(value)) })
  let assert Ok(workers) = registry.new("released-absent")
  let assert Ok(workers) = registry.register(workers, definition)
  let assert Ok(_) = postgres.submit(database, "released-absent", definition, 1)

  let signal = process.new_subject()
  let attachment =
    sinal.observe(telemetry.released(), fn(measurements, metadata) {
      process.send(signal, #(measurements, metadata))
    })
  use <- exception.defer(fn() { detach(attachment) })

  let assert Ok(Some(claimed)) =
    attempt.claim_one(
      database,
      "released-absent",
      workers,
      "released-absent-owner",
      30_000,
    )
  let execution = attempt.execute_claim_inline(claimed)
  attempt.acknowledge(
    database,
    "released-absent",
    "released-absent-owner",
    claimed,
    execution,
  )
  |> should.equal(Ok(attempt.Decided))
  attempt.release_unstarted(
    database,
    "released-absent",
    "released-absent-owner",
    claimed,
  )
  |> should.equal(Ok(False))
  process.receive(signal, within: 0) |> should.equal(Error(Nil))

  let assert Ok(sentinel_handle) =
    postgres.submit(database, "released-absent", definition, 2)
  let assert Ok(Some(sentinel_claimed)) =
    attempt.claim_one(
      database,
      "released-absent",
      workers,
      "released-absent-owner",
      30_000,
    )
  let #(sentinel_id, _, _) = attempt.claim_identity(sentinel_claimed)
  sentinel_id |> should.equal(job.id_value(sentinel_handle))
  attempt.release_unstarted(
    database,
    "released-absent",
    "released-absent-owner",
    sentinel_claimed,
  )
  |> should.equal(Ok(True))
  let assert Ok(#(_, sentinel_metadata)) = process.receive(signal, within: 5000)
  sentinel_metadata.ref.job_id |> should.equal(sentinel_id)
}
