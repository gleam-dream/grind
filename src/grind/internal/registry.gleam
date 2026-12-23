//// Collects the workers that one queue's consumer runs.
////
//// Create a `Registry` for a queue name with `new`, add each worker with
//// `register`, and pass it to `queue.start`. A registry may hold workers with
//// different input, output and error types. Each worker id and version may be
//// registered once. A consumer runs only jobs whose exact worker id, version and
//// codec versions are registered; there is no fallback to another version.

import gleam/list
import gleam/option.{type Option}
import grind/internal/due.{type Contract, Contract}
import grind/internal/ending
import grind/internal/settlement/declared
import grind/internal/worker.{type Worker}

/// Immutable worker selections for one queue name.
pub opaque type Registry {
  Registry(queue: String, workers: List(Selection))
}

/// One registered worker: the contract of the jobs it runs, its erased
/// execution (stored input version, encoded input, context, payload limit) and
/// the policies the attempt process enforces around it.
pub type Selection {
  Selection(
    contract: Contract,
    run: fn(String, String, worker.Context, Int) -> worker.Execution,
    timeout_ms: Option(Int),
    abandonment: worker.Abandonment,
    /// The worker's settlement, `None` when it declares none.
    settle: Option(declared.Settle),
    /// The worker's ending, `None` when it declares none.
    end: Option(ending.End),
  )
}

pub type RegisterError {
  EmptyQueueName
  DuplicateWorker(id: String, version: String)
}

pub fn new(queue: String) -> Result(Registry, RegisterError) {
  case queue {
    "" -> Error(EmptyQueueName)
    _ -> Ok(Registry(queue:, workers: []))
  }
}

/// Binds the typed worker before adding it to the heterogeneous registry.
pub fn register(
  registry: Registry,
  definition: Worker(input, output, error),
) -> Result(Registry, RegisterError) {
  let Registry(queue:, workers: workers) = registry
  let metadata = worker.metadata(definition)
  let worker.Metadata(
    id:,
    worker_version: version,
    input_version:,
    output_version:,
    error_version:,
    ..,
  ) = metadata
  case
    list.any(workers, fn(selection) {
      selection.contract.worker_id == id
      && selection.contract.worker_version == version
    })
  {
    True -> Error(DuplicateWorker(id:, version:))
    False -> {
      Ok(
        Registry(queue:, workers: [
          Selection(
            contract: Contract(
              worker_id: id,
              worker_version: version,
              input_version:,
              output_version:,
              error_version:,
            ),
            run: fn(input_version, encoded_input, context, max_payload_bytes) {
              worker.execute_encoded(
                definition,
                input_version,
                encoded_input,
                context,
                max_payload_bytes,
              )
            },
            timeout_ms: definition.timeout_ms,
            abandonment: definition.abandonment,
            settle: declared.erase(definition),
            end: ending.erase(definition),
          ),
          ..workers
        ]),
      )
    }
  }
}

pub fn queue(registry: Registry) -> String {
  let Registry(queue:, ..) = registry
  queue
}

/// The contracts of the jobs this node can run.
pub fn contracts(registry: Registry) -> List(Contract) {
  list.map(registry.workers, fn(selection) { selection.contract })
}

/// What a queue's settler does (docs/design/design.typ, "Settler"): the erased
/// settlement and the erased ending of each worker that declares one, under
/// the contract its jobs were admitted with. `runs` are the contracts of all
/// workers, for the report of the jobs that none of them matches.
pub type Duties {
  Duties(
    queue: String,
    runs: List(Contract),
    settlements: List(#(Contract, declared.Settle)),
    endings: List(#(Contract, ending.End)),
  )
}

pub fn duties(registry: Registry) -> Duties {
  let Registry(queue:, workers:) = registry
  let declaring = fn(declared: fn(Selection) -> Option(a)) {
    list.filter_map(workers, fn(selection) {
      declared(selection)
      |> option.map(fn(function) { #(selection.contract, function) })
      |> option.to_result(Nil)
    })
  }
  Duties(
    queue:,
    runs: contracts(registry),
    settlements: declaring(fn(selection) { selection.settle }),
    endings: declaring(fn(selection) { selection.end }),
  )
}

/// The worker that runs the jobs of exactly this contract.
pub fn select(
  registry: Registry,
  contract: Contract,
) -> Result(Selection, Nil) {
  list.find(registry.workers, fn(selection) { selection.contract == contract })
}
