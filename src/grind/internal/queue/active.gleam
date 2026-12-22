//// Tracks the private active attempt ledger for one queue coordinator.
//// Completion keeps its owning queue module's type.

import gleam/erlang/process
import gleam/list
import grind/internal/attempt
import grind/internal/queue/worker as queue_worker
import grind/telemetry

pub type ActiveAttempt(completion) {
  ActiveAttempt(
    id: Int,
    attempt_id: Int,
    epoch: Int,
    claimed: attempt.ClaimedJob,
    worker_subject: process.Subject(queue_worker.WorkerMessage),
    monitor: process.Monitor,
    completion: completion,
    phase: telemetry.AttemptPhase,
  )
}

pub fn find_active(
  active_attempts: List(ActiveAttempt(completion)),
  id: Int,
  attempt_id: Int,
  epoch: Int,
) -> Result(ActiveAttempt(completion), Nil) {
  list.find(active_attempts, fn(active) {
    let ActiveAttempt(
      id: active_id,
      attempt_id: active_attempt_id,
      epoch: active_epoch,
      ..,
    ) = active
    active_id == id && active_attempt_id == attempt_id && active_epoch == epoch
  })
}

pub fn remove_active(
  active_attempts: List(ActiveAttempt(completion)),
  id: Int,
  attempt_id: Int,
  epoch: Int,
) -> List(ActiveAttempt(completion)) {
  list.filter(active_attempts, fn(active) {
    let ActiveAttempt(
      id: active_id,
      attempt_id: active_attempt_id,
      epoch: active_epoch,
      ..,
    ) = active
    case
      active_id == id
      && active_attempt_id == attempt_id
      && active_epoch == epoch
    {
      True -> False
      False -> True
    }
  })
}

pub fn replace_active(
  active_attempts: List(ActiveAttempt(completion)),
  id: Int,
  attempt_id: Int,
  epoch: Int,
  replacement: ActiveAttempt(completion),
) -> List(ActiveAttempt(completion)) {
  list.map(active_attempts, fn(active) {
    let ActiveAttempt(
      id: active_id,
      attempt_id: active_attempt_id,
      epoch: active_epoch,
      ..,
    ) = active
    case
      active_id == id
      && active_attempt_id == attempt_id
      && active_epoch == epoch
    {
      True -> replacement
      False -> active
    }
  })
}
