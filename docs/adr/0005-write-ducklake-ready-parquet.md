# 5. Write DuckLake-ready Bronze Parquet

- Status: proposed
- Date: 2026-12-15
- Affected interface: Bronze Parquet files and attempt resume

## Context

DuckLake can register existing Parquet files in a transaction. Its strict file
registration requires physical types and partition metadata compatible with the
catalog. The previous writer produced files which the SQL insert path adapted
during publication.

## Decision

Write catalog-compatible physical types and Hive `ledger_range=<value>`
directories by default. Store UTC clock values as plain timestamps, matching
the Bronze catalog. Write typed nulls for catalog columns without a producer.

Start a fresh extraction attempt when a saved checkpoint has the previous
file format. Existing attempts can still be loaded using the insert publisher.
Keep SQL insert publication as the supported DuckLake load path.

## Consequences

The old Parquet layout, unsigned encodings and timezone annotations change.
SQL-visible Bronze values and catalog column types follow the existing catalog
contract. Direct registration can now be tested without a conversion rewrite.
