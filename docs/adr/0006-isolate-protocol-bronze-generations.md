# Isolate protocol Bronze generations during the Lake migration

- Status: proposed
- Date: 2026-12-24

## Context and problem statement

The current Bronze surface mixes native ledger records with derived snapshots,
effects, and token movements. LAKE-001 defines nine source-aligned datasets.
LAKE-002 requires enough retained evidence and a verified baseline to rebuild
the mandatory Silver models. LAKE-003 requires certified range manifests
before a generation becomes visible to readers.

## Decision

Build the nine datasets in an isolated generation. Share the native extraction
implementation and pin the same SDK and extractor versions in the historical
and live producers. Keep native XDR and original list coordinates, including
every ledger-entry change occurrence and diagnostic event. Preserve source
ordering separately from the verified order used for state reduction.

Keep legacy interfaces available during migration. Establish their column,
type, order, identity, and unit mappings from the audit, deployed schemas,
and consumer queries. Move derived semantics into versioned Silver models and
verify compatibility against both generations before switching readers.

Use the existing 10,000-ledger storage boundary. For sequence `s`, the logical
bucket ID is `s / 10000` with integer division, and the existing physical
`ledger_range` stores the first ledger of that bucket, `bucket_id * 10000`.
For example, sequences 10,000 through 19,999 belong to bucket ID 1 and physical
`ledger_range` 10,000. Scope each generation to a verified network and epoch.

## Consequences

The migration needs concurrent space for staging, the new generation, and the
legacy generation retained for rollback. The nine-dataset count gives no size
estimate because native change evidence retains complete source occurrences.
Measure capacity on representative fixtures and bounded canaries.

The initial contract and inventory are in the [LAKE-001 migration record](../lake/LAKE-001-discovery.md).
Ratify source coordinates, replay ordering, physical layout, parity, capacity,
and operational gates before approving a backfill or reader switch.

The first executable path accepts a verified local source interval within one
bucket and seals all nine datasets and their checksums together. It uses a
private on-disk staging database with explicit types. A fresh local DuckLake
catalog can verify the same rows using the same schema. Catalog verification
does not publish to a shared generation. The current CLI defaults continue to
serve the legacy contract while the new generation passes its migration gates.
