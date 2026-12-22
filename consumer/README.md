# Public Grind consumer

This separate Gleam package tests Grind through a local path dependency and public imports only. Its tests cover typed workers and outcomes (`execution_test`), retry and operator recovery (`recovery_test`), transactional resolution (`resolution_transaction_test`) and queue statistics (`statistics_test`).

The synthetic payment effect is an ETS table keyed by the caller's idempotency key (`test/consumer_effect.erl`). `fault_proxy.gleam` and `grind_fault_proxy.erl` link the repository's test-only TCP proxy for the lost-commit-reply cases.

The usage examples, one compiled module per topic, are in [examples/usage](../examples/usage/README.md).

## Run

```sh
nix develop --command bash scripts/test-postgres.sh
```

The script sets `GRIND_CONSUMER_DATABASE_URL`. Without the variable, database tests return early.
