# LAKE-001 migration discovery

This inventory records checked-out code and committed schemas. Deployment
catalogs, binaries, and image digests still require verification. The
[proposed logical inventory](bronze_contract_v1.yaml) records the nine
datasets and the target owners of all 21 legacy interfaces. The
[legacy column inventory](bronze_legacy_columns.json) maps the audit's
authority classes to all 474 physical column occurrences and records the
additional and retyped view columns observed through DuckDB readback.

## Producer pins

| Component | Checked-out revision | Go SDK | Shared extractor dependency |
| --- | --- | --- | --- |
| `stellar-ingest` | `3a33103b51eb9db9befca87fb50654492aa9ab70` | `v0.9.0` | `v0.3.7` |
| `stellar-extract` | `e5906dc4a2c01485db0fd98de35613cc4d6d52d1` (`v0.3.7`) | `v0.9.0` | Library |
| Live PostgreSQL ingester | `875f6786a3922fb9a63151d2ebec95f5c86b6387` in `ttp-processor-demo` | `v0.9.0` | `v0.3.6` |
| PostgreSQL to DuckLake flusher | Same `ttp-processor-demo` checkout | — | — |
| `stellar-raw-ledger-origin` | `8e56b7ee30b74abc4f6e6945844e194373534407` | See source module | `stellar-ingest` uses `source v0.2.7` |

The historical and live producers need one extractor pin for the new
generation. The live writer also has local extraction paths. Verify the
actual binary pins and which paths run before claiming semantic parity.

## Committed schema differences

The [historical DDL](../../internal/adapters/v3_bronze_schema.sql) and
`obsrvr-lake/postgres-ducklake-flusher/v3_bronze_schema.sql` both declare 21
tables and 474 physical column occurrences. Matching table and column names
yields these differences in the checked-out definitions.

| Legacy table | Historical DDL | Flusher DDL |
| --- | --- | --- |
| `ledgers_row_v2` | Stores `closed_at_ms` | Omits `closed_at_ms` |
| `token_transfers_stream_v1` | Stores `to_muxed` | Omits `to_muxed` |
| `contract_events_stream_v1` | Renders `event_id` and `transaction_hash` in the view from the parent transaction | Declares both as physical columns |

The audited token transfer view omitted `from` and `to`. The
[updated view](../../internal/adapters/v3_bronze_views.sql) appends both
columns after `to_muxed` so existing columns keep their ordinals. Verify both
participants against deployed consumer queries before migration. The
historical event view joins on `transaction_id` and `ledger_range`.
Certification requires that each event resolve to exactly one parent in the
generation.

### Consumers in the checked-out Lake code

| Consumer | Compatibility dependency |
| --- | --- |
| PostgreSQL to DuckLake flusher, `go/duckdb.go` | Explicit transfer copy lists include both `from` and `to`. The checked-in copy list still omits `to_muxed`. The account snapshot copy uses named columns because upgraded PostgreSQL catalogs can put account sequence fields in different positions. |
| Silver real-time transformer, `go/bronze_reader.go` and `go/bronze_cold_reader.go` | Reads Bronze contract events and produces normalized Silver transfer data. Its replay proof needs event payloads, original coordinates, and outcome evidence. |
| Query API, `go/unified_duckdb_reader.go` | Reads hot and cold contract event interfaces. Validate event identity, parent linkage, and hot/cold overlap with the deployed query path. |
| Serving projection processor, `go/explorer_events_recent_projector.go` | Reads `public.contract_events_stream_v1` with the native close time on the hot path. |

## Storage buckets and range state

The historical worker, shared extractor, and live writer compute
`ledger_range` as `(sequence / 10000) * 10000`. The storage bucket containing
ledger 9,999 has value 0. The following bucket contains ledgers 10,000 through
19,999 and has value 10,000. The range planner starts its inclusive work
intervals at the requested start, so a requested interval can cross storage
bucket boundaries. Partition-scoped certification must account for that.

The [existing range-state store](../../internal/jobs/range_state.go) keys
claims by era and inclusive range. It uses the attempt ID to fence the
transition to frozen after a successful DuckLake push. Reuse the catalog
boundary where possible. LAKE-003 also requires verified source and schema
identities, per-dataset coverage and readback evidence, durable attempt
records, and generation publication guarded by a lease fence.

## Native collection inventory for SDK v0.9.0

These are XDR paths for implementation and fixture review. They do not define
an encoded coordinate version or a state mutation order.

| Native occurrence | Collection to inspect |
| --- | --- |
| Transaction application | `LedgerCloseMeta.V0/V1/V2.TxProcessing[i]`. Link to the original `TxSet` envelope using the SDK and verify the hash and original envelope coordinate. |
| Initial fees | Each `TxProcessing[i].FeeProcessing` in close metadata V0–V2. |
| Post-apply fees | `V2.TxProcessing[i].PostTxApplyFeeProcessing`. |
| Transaction-scoped changes | `TxApplyProcessing.V1.TxChanges` or `TxApplyProcessing.V2/V3/V4.TxChangesBefore` and `TxChangesAfter`. |
| Operation-scoped changes | `TxApplyProcessing.Operations[j].Changes` in metadata V0 or `TxApplyProcessing.V1/V2/V3/V4.Operations[j].Changes`. |
| Upgrade-scoped changes | `UpgradesProcessing[i].Changes` in close metadata V0–V2. Also retain the associated `Upgrade` separately from entries declared in `LedgerHeader.Header.ScpValue.Upgrades`. |
| Native changes and restorations | `Created`, `Updated`, `Removed`, `State`, and `Restored` discriminants. `Removed` carries a key. The others carry full entries. Verify any era-specific supplemental restoration evidence. |
| Events in transaction metadata V3 | `SorobanMeta.Events[i]` and `SorobanMeta.DiagnosticEvents[i]` when `SorobanMeta` exists. |
| Events in transaction metadata V4 | `Operations[j].Events[i]`, `Events[i]` with the native `TransactionEvent.Stage`, and `DiagnosticEvents[i]`. |
| Evictions | `V1.EvictedKeys[i]` and `V2.EvictedKeys[i]`. Resolve historical V1 `Unused` entry data against fixtures and protocol definitions before fixing the retention policy. |

Walk native collections to preserve each occurrence. The SDK change reader
provides derived ingest changes and is useful for comparison. An independent
state fixture must verify effective ordering, including initial fees,
post-apply fees, and upgrades.

## Silver replay inputs to prove

| Model | Evidence plan and open check |
| --- | --- |
| State history, balances, and contract data | Replay full entry changes and separately tracked evictions and restorations from a verified predecessor baseline. Compare state keys and validity intervals against an independent checkpoint. |
| Token movements | SDK v0.9.0 exposes `EventsFromTransaction`, but that method and its helpers still read sequence, close time, and protocol version through `tx.Ledger`. The ledger-level verifier accepts full LCM and compares events with initial fees, transaction changes, and post-apply fees. Prove a supported input and validation adapter with the exact envelope, result, metadata, fee collections, and header context. Preserve ledger-wide fee and refund ordering by era. Until the proof exists, evaluate versioned same-pass Silver staging under LAKE-002. |
| Receipts and legacy effects | Receipts need original operation positions, result presence, event and mutation references, and validated fees. The legacy effects extractor starts from SDK transaction records and reads operation changes. Compare a transaction-evidence adapter with the legacy fixture output, including failed operations and state-dependent effects. |

## Local implementation evidence

- The shared extractor now propagates reader errors for the affected legacy
  extractors. The historical worker returns errors with the failed dataset,
  ledger, and wrapped cause. Fixture-based fault injection covers both
  paths. Live writer and flusher error handling and range certification still
  need work under B02, B11, and B12.
- The shared extractor also has a visitor for native change occurrences. Its
  pubnet tests compare payloads and coordinates for ledgers 49,265,371 and
  65,997,147 with their original XDR collections. The visitor adds no per-ledger
  row buffer. The physical writers, encoded coordinates, and independent
  state-order proof remain open.
- The [local extraction command](native-bronze-local.md) uses the signed
  `stellar-extract` tag `v0.4.0-alpha.1`. The five-fixture run passed through
  Parquet and private DuckLake readback. The live producer and flusher will
  need the same contract and extractor pin for deployed parity.

## Evidence still needed

- Exact source, units, nullability, and output expression or owner for each
  legacy column, plus deployment checks for B01–B18. The audit classifies
  columns and identifies defects; the full compatibility mapping needs
  runtime and fixture evidence.
- Deployed PostgreSQL hot and DuckLake cold schemas with actual migrations,
  binary pins, catalog and object partition settings, and reader dependencies.
- Actual fixture evidence for source coordinates, optionality, exact payloads,
  state ordering, and all physical sink mappings.
- Certified range and Silver replay proof, consumer dual reads, and capacity
  measurements before approving production promotion.
