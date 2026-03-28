# Payments Engine

A simple toy payments engine that reads transactions from a CSV file, applies them to client accounts, and outputs the resulting account states.

## Usage

```
cargo run -- transactions.csv > accounts.csv
```

## Design

The implementation is split into two files:

- `src/lib.rs` — all processing logic and tests
- `src/main.rs` — CLI entry point; parses the single filename argument and calls `process_file`

The public API exposes two functions:

- `process_file(filename)` — opens the file and delegates to `process`
- `process(reader, writer)` — accepts any `Read`/`Write`, used directly by tests

### Transaction processing

Records are streamed one at a time through a `csv::Reader`; the full dataset is never loaded into memory. Each record is parsed into a `Txn` enum variant (`Deposit`, `Withdrawal`, `Dispute`, `Resolve`, `Chargeback`) and applied to an in-memory `HashMap<ClientId, AccountInfo>`.

Three additional collections are maintained:

- `accounts: Vec<Option<AccountInfo>>` — a flat array of length 65536, indexed directly by `ClientId` (`u16`). Because all possible client IDs fit in a `u16`, this gives a guaranteed single array-index lookup with no hashing and better cache behaviour than a `HashMap` for workloads with many distinct clients. The trade-off is that ~5 MB is always allocated regardless of how many clients actually appear in the input.
- `transactions: AHashMap<TxnId, (TxnKind, ClientId, Decimal)>` — every accepted deposit and withdrawal, keyed by transaction ID, needed to look up amounts when a dispute/resolve/chargeback arrives. `TxnId` is `u32` so a flat array is not feasible; `AHashMap` (from the `ahash` crate) uses a non-cryptographic hash function and is substantially faster than the SipHash-based `std::collections::HashMap` for this internal, trusted data.
- `disputed: AHashSet<TxnId>` — the set of transaction IDs currently under dispute, also using `ahash` for the same reason.

### Dispute semantics

Disputes are handled differently depending on whether the referenced transaction was a deposit or a withdrawal:

- **Disputed deposit**: funds move from `available` to `held`; total is unchanged. On chargeback the held funds are removed (total decreases). On resolve they return to available.
- **Disputed withdrawal**: the withdrawal has already left the account, so `held` is increased to represent the potential obligation to reverse it; total increases temporarily. On chargeback the held funds are released back to `available` (withdrawal reversed). On resolve the held obligation is simply dropped (withdrawal stands).

An invariant maintained throughout: a transaction ID can only be inserted into `transactions` at the moment the corresponding account entry is first created, so whenever a dispute/resolve/chargeback looks up a transaction and finds it, the account is guaranteed to exist. Those branches use a direct array index and `expect` rather than `get_or_insert`, making the invariant explicit in the code.

### Testing

Testing is split across two complementary layers.

**CSV files in `testdata/`** are plain input files that can be run manually from the terminal:

```
cargo run -- testdata/test_dispute_resolve.csv
```

This makes it easy to observe the raw output, experiment with edge cases, or hand off a specific scenario to someone without asking them to read Rust. The three `test_scenario_*.csv` files are slightly more realistic multi-step sequences that don't correspond to a single unit test.

**Unit tests in `src/lib.rs`** each load one of those CSV files, capture the output, and assert exact field values. Because every assertion names the column it is checking (`available`, `held`, `total`, `locked`), a failure message points directly to which invariant was violated and for which client — making it easier to locate the bug than inspecting raw output would be. Running the full suite is just:

```
cargo test
```

Each test covers exactly one condition or edge case, so a regression is isolated to a single failing test. The CSV files and the unit tests are kept in one-to-one correspondence so that the human-readable scenario and the machine-checked assertions always describe the same thing.

The suite is divided into two groups. The majority of tests exercise a single client to keep each scenario focused. A separate set of multi-client tests (`test_multi_client_*.csv`) verifies that accounts are properly isolated from one another — that disputing or locking one client's account has no effect on others, that interleaved transactions for different clients each settle correctly, and that transaction IDs remain globally unique across clients. Two further tests (`test_client_id_boundaries.csv`) confirm correct behaviour at the u16 extremes (client IDs 0 and 65535).

### Error handling

Two concrete error types are defined — no `Box<dyn Error>` or external error-handling libraries:

- `ParseTxnError` (private) — covers malformed or logically invalid CSV records (`UnknownType`, `NonPositiveAmount`, `InvalidRecord`, `ParseInt`, `ParseDecimal`)
- `Error` (public) — covers the two failure modes that can propagate out of `process`/`process_file`: `Io(std::io::Error)` and `Csv(csv::Error)`

Bad records are never fatal. Every skipped record or ignored transaction is logged to stderr; the engine continues processing the remainder of the input. The instructions specify stdout for output, so stderr is used for diagnostic messages.

### Assumptions

- Amounts are rounded to four decimal places on input and always formatted to four decimal places on output.
- All monetary amounts (available, held, total) must remain non-negative. A withdrawal that would take available below zero is rejected. A dispute against a deposit that has already been withdrawn is similarly rejected.
- Duplicate transaction IDs are rejected.
- Transactions against a locked account are silently skipped (with a stderr message).
- `total` is always derived as `available + held` and is never stored separately.
