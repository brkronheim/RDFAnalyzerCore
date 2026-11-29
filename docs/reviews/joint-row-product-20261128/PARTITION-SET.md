# Prepared partition sets for V+jets joint rows

A partition set would let one prepared request describe several independent V+jets row products, then bind a downstream template to exactly the accepted products. The first qualification should cover four disjoint intervals from the same sealed DY file and compare their reduction against the existing unsplit capture. The [CERN EOS qualification](CERN-EOS.md) used a single interval. Concurrent copies of the same interval probe transport and worker pressure. They contribute one scientific interval regardless of how many copies finish.

## Authority and identity

The interval ledger already provides a streamed, SHA-256-pinned root plan and rejects overlapping intervals. Each logical partition ID binds the campaign, sample, file digest and tree, and half-open range. Attempts have separate IDs. Retries and storage relocation leave the prepared partition identities intact. The ordered root plan proves completeness relative to its own declared scope. A claim about the whole dataset also requires the independently pinned dataset release and coverage boundary. Use that release to bind the era, source-file bytes and size, expected entry count, tree, and authoritative allowed range union. [Interval plan](../../../core/python/rdfproduction/interval_plan.py), [partition store](../../../core/python/rdfproduction/partition_store.py), [prepared input](../../../core/python/rdfproduction/prepared_input.py)

Use two versioned, independently pinned records.

| Proposed record | Required content |
|---|---|
| `prepared-joint-row-set-v1` | Authoritative release and ledger plan digests, requested coverage ranges, normalization contract or receipt ID, shared capture settings, and ordered root member identities with their expected input scopes and capture locks. The canonical content digest identifies the prepared request. |
| `verified-joint-row-set-v1` | Prepared request ID, ordered accepted members with exact range, attempt ID, immutable row-product ID and manifest digest, and verification receipts. Include expected, covered and missing ranges, completeness relative to the request and the dataset, and an explicit approval bound to the exact missing set if required. Publish the verified index under its own digest. |

Sort by sample, committed file identity including tree, and interval start, matching the controller's root order. Preserve that sequence through projection and reduction. Record dispatch routes, mutable storage locations and transport metrics as operational evidence. Pin the prepared request and the accepted publication independently of the directories they describe.

The current product derives its scope and capture lock from execution and seals a compact local TTree plus the recorded row schema, lane order and metadata. Native capture accepts one contiguous interval and one staged `Events` input. The set should reference each native product intact. Compare each capture lock to its own pinned request, since locks intentionally differ with input range. Separately check the shared semantic contract, including family, generator-weight convention, row/bin encoding, lane identities and order, flow policy, CMS resources, and schemas. This compares only fields required to share a reduction. Capture receipts can legitimately record different scopes, attempts and run timings. [Product verification](../../../core/python/rdfproduction/joint_rows.py), [capture checks](../../../core/python/rdfproduction/joint_rows_capture.py)

## Prepared input and attempt admission

Start with prepared roots. `ledger_input` independently scans the sealed root plan to verify a supplied digest and membership. It does not authorize split descendants. For a large set, stream and verify all requested memberships in one read-only snapshot against the independently pinned digest. Repeating the full ledger scan for each of N roots makes verification quadratic. The first four-member pilot can use the existing verifier unchanged.

The current local file grant is bound to an exact scope, including range. With four distinct ranges in the same file, the existing importer performs four independent verified imports of the 506,177,171-byte source file. Reuse the same grant for retries within that scope. If larger tests show this duplication matters, separate a verified local file-object grant from per-range authorization. Each worker open would still check both, hold the verified local inode through capture and recheck it on close. Archive an explicit digest and grant for each range even when several scopes share one stored file object. A direct remote ROOT read does not satisfy the current local prepared-file grant. Remote authentication, bytes and endpoint receipts remain separate transport evidence. [Prepared input authority](../../../core/python/rdfproduction/prepared_input.py)

The interval controller already validates exact split tilings and accepts one successful artifact per partition. Its publication verifier checks the fixture moment format, so it does not yet verify production row ROOT artifacts. Add a row-product admission adapter before using the set with the real controller. The current row-product manifest establishes scope and dependencies but carries no attempt ID. The adapter should issue an attempt-bound capture request and check the returned attempt receipt against the durable dispatched attempt, the requested scope, product ID and product bytes before admission. Store the attempts and verification receipts in the index, and reference sealed row-product locations without copying ROOT payloads into the scheduler database. Use the existing fixture publication and bounded reduction as state-machine patterns. [Controller publication](../../../core/python/rdfproduction/partition_publication.py), [controller qualification](../../../examples/controller-scale/PUBLICATION.md)

Accept one artifact per admitted partition. Keep a duplicate delivery idempotent and retain late successes as evidence without replacing the accepted output. A future descendant admission should verify the full lineage from a sealed root to the ordered child ranges, then require exact non-overlapping coverage from its accepted terminal children. Reject simultaneous accepted parent and child membership. Until both descendant authorization and ROOT artifact admission exist, reject descendant set claims.

## Coverage and normalization

A product with zero admitted rows may cover its entire authorized input interval. Measure science coverage using committed source identities and range geometry. Validate each native attestation and the disjoint interval union. Do not use selected event counts, packed fill counts, or uniqueness of the run/lumi/event tuple across different files as evidence for input coverage. The current compact product's runtime entry ordinal can vary under IMT. Preserve its verified source tuple and source range binding without treating the ordinal as an original file offset.

Distinguish complete for the prepared request, explicitly approved partial for the request, unresolved, and invalid. The existing single-range approved-partial dataset receipt for the DY prefix does not approve omission of any of the four declared pilot intervals. A new partial request publication needs explicit approval identifying the exact missing set. Retain its dataset scope separately.

Check the generator-weight convention and denominator receipt independently of output yield. V+jets can normalize with a signed `Runs` sum over its resolved file list. All four ranges of one file can legitimately use the same full-file denominator. Count that file only once when deriving a denominator and keep the same scale for each range. A set spanning multiple files needs either a common frozen whole-sample normalization receipt enforced by the workers or deferred normalization using one independently verified sample receipt. A sum of independently file-normalized templates generally produces a different result. Never infer a denominator from admitted rows or automatically renormalize incomplete coverage. [Historical preparation workflow pin](../../../examples/persisted-boundaries/README.md#historical-studies)

## Reduction and Snakemake

Project each accepted product with the same pinned projector executable and scoped edit. The existing replay validates members and dependencies before and after projection and seals the replay output. Use these existing per-member receipts as reducer inputs. A set reduction can consume its independently verified member projections without concatenating the row trees. [Joint-row replay](../../../core/python/rdfproduction/joint_rows_replay.py)

Reduce deterministic bounded groups in prepared order, for example fan-in 16 with a final streamed sparse-bank accumulator. Record the algorithm, group structure, ordered child IDs, exact merge membership, and output digest for each atomic node. Retry an interrupted node from verified children. Reject duplicates and overlap before adding. Bound open files by fan-in. Peak memory still depends on occupied cells in the heaviest group or final bank. Record it separately from input count.

At every node verify identical channel/family/schema and ordered lane axes. Preserve occupied coordinates, the flow policy, exact integer counts within the representation's exact integer range, signed sums and sumw2. Addition or compensated accumulation can change floating-point order when a range is split. Compare the partitioned and independent unsplit results per coordinate against a published tolerance that accounts for cancellation and absolute contribution scale. Use the existing worker parity tolerances as the initial empirical reference and report any adjustment. Keep the chosen reduction topology and output digest fixed for the sealed publication. A matching global net yield is insufficient, especially with negative weights. [Existing controller reduction reference](../../../core/python/rdfproduction/partition_publication.py)

Snakemake should depend on the pinned prepared request and the published index or bounded index shards. A projected member is keyed by its product ID, edit, projector identity and slot setting. A reduced node depends on pinned child receipts. Preparation and verified membership come from the controller or a local qualification harness. Scheduler attempts, pending retries and replica paths remain operational state. Use the explicit accepted order from the index rather than a directory scan. The current single-product rule and the synthetic controller publication rule provide separate examples of this interface. [Historical single-product DAG pin](../../../examples/persisted-boundaries/README.md#historical-studies), [controller publication DAG](../../../examples/controller-scale/Snakefile)

## Invalidation and physical layout

| Change | Reuse rule |
|---|---|
| Global consumed JEC or another upstream resource changes | Recapture every consumer whose dependency pin changes. |
| A file is replaced or its range is redefined | Recapture only members whose prepared source content or exact range changes. Members with the same verified inputs and dependencies remain reusable. |
| A supported terminal histogram or holdout edit changes | Reuse all matching D members and reproject. |
| A new upstream observable is needed | Reject an insufficient D schema and prepare a new capture contract. |

| Physical strategy | Invalidation granularity | Remote opens | Provenance | Expected use |
|---|---|---|---|---|
| One TTree per accepted partition | One partition | Proportional to partitions, including possible repeated ROOT opens | Direct leaf and receipt | Initial design and local qualification |
| Moderate groups by target rows or bytes | Logical partition unchanged, shared container can need regeneration | Potentially fewer | Requires a verifiable partition-to-container mapping and per-piece evidence | Consider after measuring distinct-shard opens and tails |
| Sample monolith | A changed partition can force rewriting the sample | Lowest file count | Complicates retries and partial replacement | Requires strong later evidence |

The prepared set identity excludes incidental scheduling order. Its index records a canonical reduction order as scientific evidence for the reduced output's numerical identity. The physical placement of verified pieces may change without changing membership. A true repack would need a separate verified storage mapping. The existing EOS serial replay opened its small TTree twice and spent 2.97 s booking. That motivates measuring file opens. The [completed same-object ladder](CERN-EOS-CONCURRENCY-RESULTS.md) kept replay cohorts between 3.97 and 4.66 s through 16 workers. It does not choose a group size. Keep independent physical TTrees for the first partition-set qualification and measure distinct-shard opens before repacking.

## First qualification

1. Pin the existing 2022 preEE DY release and its already qualified `Events[0,20000)` scope. Prepare roots `[0,5000)`, `[5000,10000)`, `[10000,15000)` and `[15000,20000)` for that same file, tree and era. Use explicit member selection and existing local prepared-file imports.
2. Capture all four native products, verify each against its range and request, and seal exact accepted membership. Record complete coverage for the requested prefix and approved partial coverage at the dataset boundary.
3. Replay the unchanged joint bank and fixed holdout `2,1,1,*,3` separately. Compare the accepted event tuples, lane/schema inventories, sparse cells, signed weights and sumw2 against the unsplit worker and replay. Record per-member and aggregate bytes, times, RSS, admission outcomes and accounted coverage.
4. Inject duplicate receipts, wrong or stale attempt output, a missing range, an overlap, a changed lane order or resource, an empty selected range, signed cancellation and an interrupted reduction. Resume from the same accepted publication and verify the same output membership. Qualify split children separately after their input authority is implemented.

This first scientific exercise can run entirely on local storage. The independently gated EOS transport ladder can measure concurrent pressure on replicas without claiming partition-set qualification.
