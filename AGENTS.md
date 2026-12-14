# AGENTS.md

This repository provides the Open Code Protocol (OCP) server as a Go library. Applications import it, wire services from `ocp/rpc/` and workers from `ocp/worker/`, and run them with `grpc/app`. There is no server `main` here.

If a task assignment explicitly specifies its own procedure (which checks to run, how to pin a dependency), follow it where it differs from the procedures here. It never loosens a safety rule in this file.

## Building, testing and safety

Use the Go version in [go.mod](go.mod). Start Docker for the store tests, which launch Postgres and DynamoDB Local containers. The standard local checks run from the repository root.

```sh
go build ./...
go vet ./...
go mod tidy -diff
make test
```

`go mod tidy -diff` reports required module file changes without writing them. [CI](.github/workflows/test.yml) runs only `make test` (`go test -cover ./...`).

Never read or expose real secrets, credentials, credential files or private keys. Use isolated test data and identities. Synthetic test credentials and locally generated test keypairs are permitted for isolated development and testing.

Never modify production or shared infrastructure, operate on production data or initiate real financial transactions, including through operational tools. Development dependencies, downloads and isolated tests with development services are permitted within these limits. Even `NewTestDataProvider` wires a Solana testnet client alongside its memory stores.

## Stores and transactions

- Check the existing `Store` interface and sentinel errors under `ocp/data/` before adding a method. Update every applicable memory, Postgres, DynamoDB and cache implementation. Add cases to the shared `tests/tests.go` suite and run them against each applicable backend.
- For stores exposed through the provider, update `DatabaseData` and `DatabaseProvider` in [internal.go](ocp/data/internal.go). Pass independently constructed stores such as currency exchange and messaging directly to their consumers.
- Update test-only Postgres DDL in the store's `store_test.go` when the schema changes. Check DynamoDB table provisioning helpers for key and index changes. Coordinate production migrations separately.
- Respect caller cancellation and deadlines. Avoid imposing store-local timeouts.

Use `Provider.ExecuteInTx` for multi-store writes. Choose isolation for the whole operation (the default is read committed). Never nest provider transaction scopes. Pass the closure's context through every layer, including reads that must see earlier writes. Verify each store method uses the [Postgres transaction](database/postgres/db.go) at sufficient isolation. A direct database call can bypass it, and losing the context can start a separate transaction.

Return errors from the closure to roll back and propagate commit failures. Test rollback on Postgres by forcing a later error and checking from outside the transaction that earlier writes are absent, as in [the task store test](ocp/data/task/postgres/store_test.go). The memory provider calls the closure directly and provides no cross-store rollback.

## Financial correctness and concurrency

**Intent submission.** In [SubmitIntent](ocp/rpc/transaction/intent.go), commit the intent, actions, fulfillments, required nonce reservations, supporting records, history, ledger effects and durable task enqueue atomically. Roll back on task preparation or enqueue errors. Run best-effort callbacks and immediate task execution only after commit. Leave fulfillment submission decisions to the sequencer's scheduler.

**Ledger.** Create the balance record atomically with the timelock account. Commit one-way unlocks with the corresponding timelock update and deltas with the records that produce them. Require an explicit, tested [delta rule](ocp/balance/delta.go) before accepting a new money-moving intent shape. Reject unsupported combinations. Apply deferred deltas when the action's quantity is set.

Acquire row locks in [deterministic order](ocp/data/balance/record.go) by token account, then delta kind. Check for overflow when combining deltas. Never merge drains or closes. In-process locks only reduce contention. Enforce these predicates in the [database update](ocp/data/balance/postgres/model.go) and test concurrent attempts.

- Debits, drains and closes require open, locked accounts. Require sufficient funds for debits, an exact balance match for drains and zero quarks for closes. Drains also close the account.
- Credits require an open account and remain valid after unlock. Cost-basis-only corrections move no quarks and require neither an open nor a locked account.

Ignore ledger credits to non-timelock destinations and reject non-credit deltas on untracked accounts. A missing ledger row for a timelock account is an error.

After unlock, funds can move independently on chain. Exclude unlocked balances from managed reads and totals. Use locked ledger records for managed balances and blockchain data for external accounts.

**Amounts.** Use integer quarks with the correct mint's scale. Keep configured token amounts in `uint64` quarks. Check per-mint bounds on client amounts and totals, precision against mint decimals, and overflow before arithmetic or signed conversions. Ledger deltas must fit `MaxDeltaQuarks`.

Keep ledger cost basis in signed `int64` micro-USD. It can be negative. Never do floating-point USD arithmetic in the ledger. Use the shared cost basis conversions at input and output. Reuse `ocp/currency/` helpers for rates, valuations and fees. Preserve precision, fee allocation, rounding and tolerances. Where clients expect a core mint amount in USD, sum the applicable quarks first and divide once by `CoreMintQuarksPerUnit` to match client rounding.

## RPCs and API contracts

[ocp-protobuf-api](https://github.com/code-payments/ocp-protobuf-api) owns the public OCP schemas. Import its generated Go code and preserve wire compatibility, public names and documented behavior. The vendored Geyser client protos are separate. Regenerate them from `ocp/worker/geyser/api/` with [its Makefile](ocp/worker/geyser/api/Makefile).

- Check the endpoint contract and handler together. Preserve request validation, stream message order, required signers and the exact signed payload. For signed protobuf requests, clear the corresponding signature field before verification with `ocp/auth`. Verify nested authorities and client signatures over the expected instructions or transaction messages separately where required. Add endpoint metrics.
- Preserve handler and integration gates. Verify which `ocp/integration/` hooks the consuming application supplies before relying on their enforcement. Apply the relevant antispam and AML checks to new money movement, respecting intent-specific daily limits and exemptions.
- Keep local intent action simulation against cached state. Validate external state separately. Preserve each flow's recent blockhash or nonce requirements. Acquire nonces for the correct environment and purpose, reserve them with the signature and release unused claims. Check compute budgets when changing instructions.

## Workers and asynchronous processing

Implement `worker.Runtime.Start(ctx, interval)`. Propagate cancellation through loops and retries. Back off on transient failures and stop retrying on cancellation. Preserve worker traces and metrics.

Task delivery is at least once. Attempts can run concurrently, out of order and across processes. Make `TaskExecutor` idempotent and deduplicate effects durably by task ID. Return errors so the scheduler can retry with backoff. Preserve recovery of pending tasks and surface terminal failures when retries run out.

Treat Geyser updates as unreliable, unordered hints. Make handlers idempotent. Verify finalized state through an independent Solana RPC before making authoritative decisions. Keep backup workers able to recover even if no notifications arrive.

During shutdown, use `Drain` after health switches to `NOT_SERVING` to retract cross-instance registrations and end long-lived streams. Otherwise `GracefulStop` can block indefinitely. Keep resources needed by in-flight RPCs until `Stop`. Make both cleanup hooks idempotent.

## Configuration and code conventions

- Follow the package's typed `ConfigProvider` and `WithEnvConfigs` pattern. Use `config/memory` for test overrides.
- Use pointers when absence differs from a zero value. Comment only non-obvious record fields. Derive values from existing state where possible. Append persisted enum values without changing ordinals. Preserve stored encodings, including JSON tags inside blobs.
- Preserve sentinel errors. Follow local wrapping conventions (`github.com/pkg/errors` or `%w`) and check for callers that compare errors directly before wrapping. Map failures to the endpoint's result, structured error or gRPC status. Return a generic `codes.Internal` error for unexpected failures. Log a warning safely with structured `zap` fields and `client.InjectLoggingMetadata` in RPC handlers.

## Commits and PRs

Use `type(scope): summary` for every commit subject and PR title. Choose `feat`, `fix`, `refactor`, `perf`, `test`, `docs`, `chore`, `ci` or `build`. The optional scope names the area. Start the imperative summary lowercase. Mark breaking changes with `!` after the type or scope.

PRs are squash-merged to `main`.
