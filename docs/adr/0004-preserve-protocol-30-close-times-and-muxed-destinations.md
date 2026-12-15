# 4. Preserve Protocol 30 close times and muxed destinations

- Status: proposed
- Date: 2026-12-14
- Affected interfaces: Bronze ledger and token-transfer Parquet files and DuckLake views

## Context

CAP-88 provides millisecond close times in the SCP close value. CAP-84 enables
muxed contract addresses. The Stellar Asset Contract can emit a destination as
a base contract address and a separate numeric muxed ID.

## Decision

Add `closed_at_ms` to the ledger table as a UTC timestamp at millisecond
precision. Keep `closed_at` at whole-second precision. Store the precise time
once per ledger. Consumers can join other tables on ledger sequence to access
it.

Add nullable `to_muxed` to token transfers. It carries the full `W…` or
`M…` address when available. A numeric muxed ID and a base destination can
be combined to produce a full address. Text and hash memos leave this column
null. Preserve the existing destination field.

Use the shared extractor for both fields and for SCP close-value signatures.
Add the two columns to existing DuckLake catalogs before recreating views.

## Consequences

This change is additive. Newly extracted pre-Protocol-30 ledgers have
`closed_at_ms` equal to `closed_at`. The DuckLake view can supply that same
value for existing pre-Protocol-30 rows. Previously ingested Protocol 30
rows need replay to acquire their exact millisecond value. Token-transfer
rows written before this change need replay to populate `to_muxed` where
available.

Parquet files written before this change can still be published. The
publisher matches columns by name and the new DuckLake columns accept nulls.
The current live flusher names its destination columns, so it can write to
the widened tables. Live ingestion needs a separate producer update to
populate the new values.

## Alternatives considered

Replacing `closed_at` with the precise timestamp would change the existing
output contract. Repeating `closed_at_ms` in each event table would store a
ledger property at row granularity.
