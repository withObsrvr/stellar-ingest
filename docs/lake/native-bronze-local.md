# Extract a native Bronze range

`stellar-ingest extract-native` writes all nine versioned native datasets as
Parquet and returns a `stellar-ingest.native-local/v1` JSON receipt. The input
is a verified file of consecutive bare `LedgerCloseMeta` XDR records covering
one inclusive interval within a single 10,000-ledger bucket. Obtain the
network, epoch, file digest, and ending ledger hash from the source manifest.

```sh
stellar-ingest extract-native \
  --input "$LCM_FILE" --network mainnet --epoch "$SOURCE_EPOCH" \
  --start "$START" --end "$END" \
  --source-sha256 "$SOURCE_SHA256" --end-ledger-hash "$END_LEDGER_HASH" \
  --output-dir ./native-bronze
```

The output directory appears after source verification, export, and exact
Parquet readback. Each table has a named, typed file, including datasets with
zero rows. The receipt records per-file row counts and SHA-256 digests. Retry
with identical scope and build to verify the existing output and return its
receipt. A mismatched or damaged output fails the retry. The bounded source
reader rejects an XDR record larger than 256 MiB. Split larger ranges on
bucket boundaries and use one output path per range.

Pass `--ducklake-extension /path/to/ducklake.duckdb_extension` to exercise a
private file-backed catalog before sealing. The DuckLake extension must match
the DuckDB version linked into the executable. The attempt verifies the data
through logical `bronze` views over the private `bronze_store` tables and then
discards the scratch catalog. The Parquet and receipt are the durable outputs.

The native coordinates count from zero in their original collections. Compact
transaction and operation IDs retain the existing one-based TOID convention.
Transaction metadata and all native event and change unions retain XDR. The
entry-change stream is evidence for a future reducer. Its storage order does
not specify effective protocol apply order. Signed 128-bit amounts inside
ScVal remain exact in XDR, and unsigned native values use Parquet unsigned
integer fields where exposed as typed columns.

The local receipt is for verified files and carries no production readiness
or watermark. Shared catalog certification, continuous follow, Silver model
replay, compatibility cutover, and production canaries remain separate
release gates.
