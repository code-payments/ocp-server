# AGENTS.md

This repository provides the Open Code Protocol (OCP) server as a Go library. Applications import it, wire services and workers, and use `grpc/app` for the application lifecycle. There is no server `main` here.

Protocol-specific code lives under `ocp/`, with RPC services in `ocp/rpc/`, background workers in `ocp/worker/` and data stores in `ocp/data/`. When adding services, workers or stores, follow neighbouring implementations, including their configuration, metrics and testing patterns.

If a task assignment explicitly specifies its own procedure (which checks to run, how to pin a dependency), follow it where it differs from the procedures here. It never loosens a safety rule in this file.

## Building, testing and safety

Use the Go version in [go.mod](go.mod). Postgres and DynamoDB Local store tests need Docker. Run the standard local checks from the repository root.

```sh
go build ./...
go vet ./...
go mod tidy -diff
make test
```

[CI](.github/workflows/test.yml) runs only `make test`. Even with memory stores, `NewTestDataProvider` configures a Solana testnet client.

Never read or expose real secrets, credentials, credential files or private keys. Use isolated test data and identities. Synthetic test credentials and locally generated test keypairs are permitted for isolated development and testing.

Never modify production or shared infrastructure, operate on production data or initiate real financial transactions, including through operational tools. Development dependencies, downloads and isolated tests with development services are permitted within these limits.

## Stores and transactions

- Check the existing store contract before extending it. Keep all applicable memory, persistent and cache implementations consistent. Extend the shared conformance suite and run it against each applicable backend.
- Update the [data provider](ocp/data/internal.go) for stores it exposes. Keep independently constructed stores wired directly to their consumers.
- Update Postgres test DDL and applicable DynamoDB provisioning helpers with schema changes. Coordinate production migrations separately.
- Honor caller cancellation and deadlines. Avoid store-local timeouts.

Use `Provider.ExecuteInTx` for multi-store writes. Never nest provider transaction scopes. Pass the closure's context through every layer and verify that each read and write actually joins the [Postgres transaction](database/postgres/db.go) at sufficient isolation. Calls on the database handle can bypass it.

Return errors from the closure to trigger rollback and propagate commit failures. [Test rollback on Postgres](ocp/data/task/postgres/store_test.go) by forcing a later failure and checking from outside the transaction that earlier writes are absent. Memory stores provide no equivalent cross-store guarantees.

## Financial correctness and concurrency

Commit financial writes, history, ledger changes and durable task scheduling in the originating transaction. For intent submission, include the intent, actions, fulfillments and required nonce reservations. Run external side effects, best-effort callbacks and immediate task execution only after commit.

Require explicit, tested [delta rules](ocp/balance/delta.go) before accepting new money-moving intent shapes. Reject unsupported combinations. Create ledger records with their timelock accounts and commit one-way unlocks with the corresponding timelock updates. After unlock, funds can move independently on chain. Exclude stale balances from managed reads and totals.

Enforce balance and account state predicates in database updates. Acquire row locks in deterministic order. Process-local locks only reduce contention. Follow the [store contract](ocp/data/balance/store.go) and [shared tests](ocp/data/balance/tests/tests.go) for lifecycle and concurrency rules. Check the [ledger tests](ocp/balance/ledger_test.go) for untracked accounts and missing records.

Use integer quarks, including `uint64` for configured token amounts. Enforce mint-specific precision and bounds on individual amounts and totals. Check for overflow before arithmetic and signed conversions. Calculate ledger cost basis in signed `int64` micro-USD, allowing negative values. Never use floating-point arithmetic for USD amounts in the ledger. Preserve fee allocation, precision, rounding, tolerances and client calculation order. For core mint USD totals, sum quarks before dividing once by `CoreMintQuarksPerUnit`.

## RPCs and API contracts

[ocp-protobuf-api](https://github.com/code-payments/ocp-protobuf-api) owns the public OCP schemas. Import its generated Go code and preserve public names, wire compatibility and documented behavior. Regenerate the vendored Geyser client separately by running `make` in [its API directory](ocp/worker/geyser/api/).

- Preserve each endpoint's validation, stream sequence, authentication and authorization. Verify signatures against the exact payload and required signers for requests, nested authorities and transactions as applicable. Use `ocp/auth` for signed requests. Include endpoint metrics.
- Preserve integration gates. Verify which `ocp/integration/` hooks the consuming application supplies before relying on their enforcement. Apply the relevant antispam and AML checks, including intent-specific limits and exemptions.
- When changing transaction flows, preserve each flow's validation requirements, including required simulation and separate external-state checks, nonce or recent blockhash handling and compute-budget constraints.

## Workers and asynchronous processing

Implement `worker.Runtime`. Propagate cancellation through loops and retries, back off on transient failures and preserve traces and metrics.

Task delivery is at least once. Attempts can overlap across processes and arrive out of order. Make executors idempotent and deduplicate effects durably by task ID. Return errors for retry, recover pending work and surface terminal failures.

Treat Geyser updates as unreliable, unordered hints. Make handlers idempotent. Verify finalized state through an independent Solana RPC before authoritative decisions. Recovery must work even if no notifications arrive.

In `Drain`, retract cross-instance registrations and end long-lived streams before `GracefulStop` can block on them. Keep resources needed by in-flight RPCs until `Stop`. Make both cleanup hooks idempotent.

## Configuration and code conventions

- Follow local typed configuration and test override patterns. Use pointers when absence differs from zero. Document only non-obvious record fields and derive values from existing state where possible.
- Append persisted enum values without changing ordinals. Preserve stored encodings, including JSON tags inside blobs.
- Preserve sentinel error semantics. Check for direct comparisons before wrapping. Respect each endpoint's result, structured error and gRPC status mappings. Log unexpected failures safely with structured request metadata and return a generic `codes.Internal` error.

## Commits and PRs

Use `type(scope): summary` for every commit subject and PR title. Choose `feat`, `fix`, `refactor`, `perf`, `test`, `docs`, `chore`, `ci` or `build`. The optional scope names the area. Start the imperative summary lowercase. Mark breaking changes with `!` after the type or scope.

PRs are squash-merged to `main`.
