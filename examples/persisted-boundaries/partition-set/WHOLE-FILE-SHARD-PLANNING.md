# Plan whole-file Boundary D scientific shards

Seal the controller's accepted coverage for one sample and era. Supply a
source inventory whose entries include `sha256`, `tree`, `entries`, `bytes`
and `era` from the prepared file metadata. The inventory is a JSON object
with `schema: rdf-vjet-d-source-inventory-v1` and a `files` array. The
inventory pin is insensitive to file enumeration order.

The optional `key` should be a stable, unique catalog identifier for the
same logical source slot. Replacing that slot's file with a different
content digest recaptures its existing D shard. Unchanged immutable
sources keep their memberships even if their catalog keys change.
Storage paths and locators are supplied separately for capture.

Choose a target using measured capture cost for the same analysis and
sample class. Supply a positive integer `capture_ms` for every source
when using a capture target. Other available targets are `entries`,
`bytes`, or `retained_bytes` using a pinned coarse retention estimate.
Use `--max-files` alone for fixed counts or alongside the target to cap
new shards. Include the intended graph startup allowance when
translating an end-to-end budget into an additive per-source target.
To compare or enforce several work limits, supply repeated
`--ceiling METRIC=LIMIT` flags or a `ceilings` map in the workflow policy.
For example, combine `--ceiling bytes=2000000000` and
`--ceiling retained_bytes=64000000` with a capture target. An indivisible
input larger than any target is planned alone.

```bash
python3 -m rdfproduction.joint_rows_shard_plan inventory-id inventory.json
python3 -m rdfproduction.joint_rows_shard_plan plan controller.sqlite inventory.json shard-plan.json \
  --expect-controller "$CONTROLLER_PLAN_ID" --expect-inventory "$INVENTORY_ID" \
  --metric capture_ms --target "$CAPTURE_TARGET_MS" --max-files "$FILE_CAP"
python3 -m rdfproduction.joint_rows_shard_plan verify shard-plan.json --expect "$SHARD_PLAN_ID"
```

The ledger roots for each source must cover its full tree exactly. Existing
finer roots can be kept together inside one whole-source packing unit.
When an oversized file needs actual sub-file capture, seal the intended
ranges in the ledger and mark that file `split_ranges: true`. Each tiled
range then receives a standalone recipe for the existing range path.
The planner checks overlaps and gaps and does not infer split points.

To revise a plan use a fresh destination and pass `--previous` and
`--expect-previous` for the sealed prior plan of the same sample and
campaign. Removed files affect only their former shards. A replacement
with a stable key affects that key's shard. Additions are packed into
new shards, leaving all existing shards reusable. A traditional target guides new packing. Explicit `ceilings` also apply
inside an affected carried bucket, so a replacement above a limit is isolated
and reported for operator review instead of being grouped automatically.
Limits are evaluated independently inside each prior bucket. An intentional full repack starts without a prior
plan. Repeated single-file additions can leave undersized shards, so
batch known additions when practical.

Each recipe contains its exact controller partition IDs, half-open ranges
and immutable prepared source IDs. Recipe identity excludes planning
estimates, input enumeration order and operational storage paths. The
plan identity additionally pins the source inventory, controller plan,
packing policy, and prior plan when supplied. Verification from a pinned
archive checks the recipe identities and reconstructed coverage without
opening any input TTree. Capture attestation is responsible for proving
the actual product bytes, upstream dependencies and event membership.

Canonical order within a shard is file identity then range. Incremental
plans can contain interleaved source membership across shards. A replay
that needs dataset-wide canonical source order must preserve each
source's segment identity when reducing contributions.
