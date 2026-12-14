# AGENTS.md

This repository provides the Open Code Protocol (OCP) server as a Go library. Applications import it, wire services from `ocp/rpc/` and workers from `ocp/worker/`, and run them with `grpc/app`. There is no server `main` here.

Check which hooks the application supplies through `ocp/integration/`. The default `Antispam` and `Moderation` integrations allow everything. The default `SubmitIntent` integration adds no restrictions and schedules no tasks. If the application schedules tasks, supply a `TaskExecutor`. The default executor fails every task so orphaned work surfaces.

If a task assignment explicitly specifies its own procedure (which checks to run, how to pin a dependency), follow it where it differs from the procedures here. It never loosens a safety rule in this file.

## Building, testing and safety

Use the Go version in [go.mod](go.mod). Start Docker for the store tests, which launch Postgres and DynamoDB Local containers. Run all four checks from the repository root for every change, including documentation.

```sh
go build ./...
go vet ./...
go mod tidy -diff
make test
```

`go mod tidy -diff` reports required module file changes without writing them. [CI](.github/workflows/test.yml) runs only `make test` (`go test -cover ./...`). For a focused run during development, use `go test -run TestValidateIntentQuarks ./ocp/rpc/transaction`.

Never read or expose secrets, credentials, credential files or private keys. Use isolated test data and identities. Never modify production or shared infrastructure, operate on production data or initiate real financial transactions, including through operational tools. Development dependencies, downloads and isolated tests with development services are fine within these limits. Even `NewTestDataProvider` wires a Solana testnet client alongside its memory stores.

## Stores and transactions

- Check the existing `Store` interface and sentinel errors under `ocp/data/` before adding a method. Update every applicable memory, Postgres, DynamoDB and cache implementation. Add cases to the shared `tests/tests.go` suite and run them against each applicable backend.
- For stores exposed through the provider, update `DatabaseData` and `DatabaseProvider` in [internal.go](ocp/data/internal.go). Pass independently constructed stores such as currency exchange and messaging directly to their consumers.
- Update test-only Postgres DDL in the store's `store_test.go` when the schema changes. Check DynamoDB table provisioning helpers for key and index changes. Coordinate production migrations separately.
- Respect caller cancellation and deadlines. Avoid imposing store-local timeouts.

Use `Provider.ExecuteInTx` for multi-store writes. Pass the closure's context through every layer, including reads that must see earlier writes. Check each method down to the SQL. A direct call on the database handle can bypass the transaction. The [Postgres helpers](database/postgres/db.go) carry the transaction in context. Store-level `ExecuteInTx` reuses it if the isolation level suffices and can start a separate transaction if the context is lost. The default is read committed. Choose isolation for the whole operation and never nest provider transaction scopes.

Return errors from the closure to roll back and propagate commit failures. Test rollback on Postgres by forcing a later error and checking from outside the transaction that earlier writes are absent, as in [the task store test](ocp/data/task/postgres/store_test.go). The memory provider calls the closure directly and provides no cross-store rollback.

## Financial correctness and concurrency

**Intent submission.** In [SubmitIntent](ocp/rpc/transaction/intent.go), commit the intent, actions, fulfillments, required nonce reservations, supporting records, transaction history, balance changes and durable task enqueue in one database transaction. Propagate failures from `GetTasksToSchedule` and `Enqueue`. Run best-effort `OnSuccess` and immediate task execution only after commit. Leave fulfillment submission decisions to the sequencer's scheduler.

**Ledger.** Create the balance record with the timelock account via `CreateRecordInTx`. Commit the one-way transition to unlocked with the corresponding timelock update. Call `ApplyDeltasInTx` in the transaction that writes the records producing the deltas. Add and test a [delta rule](ocp/balance/delta.go) before accepting a new money-moving intent shape. Fail unsupported combinations with `ErrUnsupportedBalanceChange`. Apply deferred actions when their quantity is set.

Keep [delta ordering](ocp/data/balance/record.go) deterministic by token account and then kind so transactions acquire row locks consistently. Preserve overflow checks when combining deltas. Never merge drains or closes. In-process locks only reduce contention. Enforce the following conditions in the [database update](ocp/data/balance/postgres/model.go) itself and test concurrent attempts.

- Debits, drains and closes require an open, locked account. A debit requires sufficient funds. A drain must match the entire balance and closes the account. A close requires zero quarks.
- Credits require an open account and may still land after unlock. A `DeltaAdjustUsdCostBasis` correction moves no quarks and requires neither an open nor a locked account.

In `ApplyDeltasInTx`, ignore credits to non-timelock destinations and reject non-credit deltas on untracked accounts. A missing ledger row for a timelock account is an error.

After unlock, funds can move independently on chain. Exclude stale unlocked balances from managed reads and totals. Use `CalculateFromCache` for managed accounts and preserve `ErrNotManagedByCode` when there is no locked record. Use `CalculateFromBlockchain` for external accounts.

**Amounts.** Use integer quarks with the correct mint's scale. Keep configured token amounts in `uint64` quarks. Check per-mint bounds on client amounts and totals, precision against mint decimals, and overflow before arithmetic or signed conversions. Ledger deltas must fit `MaxDeltaQuarks`.

Keep ledger cost basis in signed `int64` micro-USD. It can be negative. Never do floating-point USD arithmetic in the ledger. Use `UsdCostBasisFromFloat` for consistent rounding at input and `UsdCostBasisToFloat` at output. Reuse `ocp/currency/` helpers for rates, valuations and fees. Preserve calculation precision, fee allocation, rounding and tolerances. Where clients expect a core mint amount in USD, sum the applicable quarks first and divide once by `CoreMintQuarksPerUnit` to match client rounding.

## RPCs and API contracts

[ocp-protobuf-api](https://github.com/code-payments/ocp-protobuf-api) owns the public OCP schemas. Import its generated Go code and preserve wire compatibility, public names and documented behavior. The vendored Geyser client protos are separate. Regenerate them from `ocp/worker/geyser/api/` with [its Makefile](ocp/worker/geyser/api/Makefile).

- Check the endpoint contract and handler together. Preserve request validation, stream message order, required signers and the exact signed payload. For signed protobuf requests, clear the corresponding signature field before verification with `ocp/auth`. Verify nested authorities and client signatures over the expected instructions or transaction messages separately where required. Add endpoint metrics.
- Preserve handler and integration gates such as `AllowCreation`. Apply the relevant antispam and AML checks to new money movement. Check the intent-specific rules, including daily limits and exemptions.
- Keep local intent action simulation against cached state. Validate external state separately. When building Solana transactions, use `ocp/transaction/` helpers where applicable. Select nonces for the right environment and purpose, use the pool or direct acquisition as the flow requires, reserve with the signature and release unused claims. Preserve recent blockhash handling for flows such as stateless swaps. Check compute budgets when changing instructions.

## Workers and asynchronous processing

Implement `worker.Runtime.Start(ctx, interval)`. Follow the worker's state and cursor handling when paging batches. Propagate cancellation through loops and retries. Back off on transient failures and stop retrying on cancellation. Start traces from the context's metrics provider, pass the traced context onward and record worker metrics.

Task delivery is at least once. Attempts can run concurrently, out of order and across processes. Make `TaskExecutor` idempotent and deduplicate effects durably by task ID. The task version check happens after execution. Return errors so the scheduler can retry with backoff. Preserve the pending task sweep, `NextAttemptAt` and terminal `StateFailed` after attempts are exhausted.

Treat Geyser updates as unreliable, unordered hints. Make handlers idempotent. Verify finalized state through an independent Solana RPC before making authoritative decisions. Keep backup workers able to recover even if no notifications arrive.

During shutdown, use `Drain` after health switches to `NOT_SERVING` to retract cross-instance registrations and end long-lived streams. Otherwise `GracefulStop` can block indefinitely. Keep resources needed by in-flight RPCs until `Stop`. Make both cleanup hooks idempotent.

## Configuration and code conventions

- Follow the package's typed `ConfigProvider` and `WithEnvConfigs` pattern. Use `config/memory` for test overrides.
- Use pointers when absence differs from a zero value. Comment only non-obvious record fields. Derive values from existing state where possible. Append persisted enum values without changing ordinals. Preserve stored encodings, including JSON tags inside blobs.
- Preserve sentinel errors. Follow local wrapping conventions (`github.com/pkg/errors` or `%w`) and check for callers that compare errors directly before wrapping. Map failures to the endpoint's result, structured error or gRPC status. Return a generic `codes.Internal` error for unexpected failures. Log a warning safely with structured `zap` fields and `client.InjectLoggingMetadata` in RPC handlers.

## Commits and PRs

Use `type(scope): summary` for every commit subject and PR title. Choose `feat`, `fix`, `refactor`, `perf`, `test`, `docs`, `chore`, `ci` or `build`. The optional scope names the area. Start the imperative summary lowercase. Mark breaking changes with `!` after the type or scope.
