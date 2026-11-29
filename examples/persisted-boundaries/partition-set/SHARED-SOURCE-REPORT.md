# Shared-source Boundary D qualification

**Historical qualification.** This report retains the original process-reuse measurements. The current release uses whole-source capture and independently attested exceptional ranges. [Current release workflow](../../../docs/PERSISTED_PRODUCTS.md)

## Prepared sources and range leases

The same 506,177,171-byte DY NanoAOD file was imported once. Import took 4.92 s wall and 8.05 s process CPU, including tree inspection. The earlier ten-range preparation copied and hashed 5,061,771,710 source bytes. One immutable prepared source replaces the ten copies. The source ID binds content digest, size, tree and entry count. Each lease separately binds the sample, era, controller root, and exact half-open range. The capture request and captured artifact retain the sealed plan authority. A surviving range can keep its lease across a plan revision within the same campaign.

| Range leases | Build and write wall | Open and check wall | Additional full-file bytes hashed |
|---:|---:|---:|---:|
| 1 | 2.7 ms | 1.1 ms | 0 |
| 10 | 36.8 ms | 15.6 ms | 0 |
| 50 | 105.6 ms | 29.5 ms | 0 |
| 100 | 142.3 ms | 51.5 ms | 0 |

The range timings include checks of live file metadata. The two tiny native-file imports in the Snakemake test produced four leases. The revised range plan reused the source imports. The live path fails if a source is replaced or modified under its existing attestation. An independently pinned archive remains verifiable with its original source identity. On a different filesystem or boot, restore and verify the source bytes once, then mint local leases from the restored scopes.

## Capture scaling

One slot, the same first 20,000 entries, ten exact 2,000-entry products in every mode, and one pinned CPU per measurement. These are native results using a prepared source. The separate complete-pipeline timings include the Python attestation and publication overhead.

| Partitions per process | Capture mode | Events opens | Events bytes read | Booking CPU | Run CPU including output | Native CPU | Wall | Peak RSS |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | Independent | 10 | 33,013,959 | 88.41 s | 12.33 s | 105.63 s | 107.00 s | 844,800 KiB |
| 2 | Sequential | 10 | 33,013,959 | 64.58 s | 9.29 s | 77.16 s | 78.15 s | 872,388 KiB |
| 5 | Sequential | 10 | 33,013,959 | 50.59 s | 7.52 s | 60.59 s | 62.13 s | 875,488 KiB |
| 10 | Sequential | 10 | 33,013,959 | 45.36 s | 6.81 s | 54.30 s | 55.66 s | 877,008 KiB |

Each scope ran one independent RDF graph and event loop. There were 30 native TFile opens per full set, including output-related opens, and separate bounded event-key reads during Python attestation. A ten-range verified sequence used 72.52 CPU s including attestation, versus 132.67 s for ten individually verified captures with the same worker. Corresponding full capture walls were 73.92 and 134.27 s. Peak RSS was 873,948 and 846,316 KiB. Ten independent leaves and ten sequential leaves matched exactly in per-range dependency digest, ordered admitted rows and fill bytes, lane and coordinate schema, axes, counts, signed sums, variances, and flows. All three aggregate terminal edits matched fresh. A deliberate range-two sink failure preserved the first completed output and stopped the worker. The existing single-config TTbar path matched its independent reference.

Reuse the warm native process for up to ten compatible roots. Each ROOT input and graph still opens independently, with overlapping physical basket reads across adjacent ranges. In the controlled diagnostic, one graph over the full 20,000 entries cost 13.82 native CPU s and read 12,883,408 Events bytes. Post-hoc routing matched the independently captured shard physics. Its provenance still described the union, so it remains a diagnostic. Native timing isolates input setup, booking and Analyzer::run. Event loop, encoding, and close within Analyzer::run were not split artificially. The wrapper separately measured per-range attestation. Admission and publication each still revalidate runtime/resource identities and artifact evidence per range.

## Iteration economics

CPU seconds for the fixed ten-range DY slice. The three eligible edits were bin regrouping, a tighter cut, and the event holdout. Their fresh times were 13.29, 13.30 and 12.82 s. Verified replay was 0.63, 0.60 and 0.61 s. Full startup charges 8.05 s once for source import, 3.58 s for request planning, 7.41 s for admission, and 7.27 s to publish. The longer invalidation sequence below is a cost model based on the measured phases, with real recapture correctness independently qualified in the two-file tests.

| Strategy | Source import | Initial D capture plus plan/admission/publish | Three eligible edits | One range repair | Source-wide repair | Global recapture | Total CPU | Source bytes read |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| Always fresh | 0 | 0 | 39.41 | 12.82 | 12.82 | 12.61 | 77.66 | About 77.7 MB ROOT reads |
| Independent capture with shared source | 8.05 | 150.93 | 1.84 | 26.00 | 158.98 | 150.93 | 496.73 | 1,012,354,342 import bytes plus about 101.7 MB native Events reads |
| Bounded sequential capture with shared source | 8.05 | 90.78 | 1.84 | 26.00 | 98.83 | 90.78 | 316.28 | Same logical import and native Events byte basis |

The range estimate uses a 14.41 s single-leaf capture, one-tenth of full admission, and a full request planning and publication pass. The file-wide column charges a new verified import and all ten captures. The global column retains the same source import. Bounded Python attestation reads are excluded from the Events byte estimate and included in capture CPU. Comparing steady eligible edits after a single initial capture, fully charged break-even moved from **13 to 8**. The tested short edit sequence still favors fresh. Per-range booking and repeated publication verification are the remaining measured costs.

## Multi-file release qualification

Two unmodified NanoAOD files of the same 2022 preEE DY sample were selected from the pinned CMS catalogue evidence and verified against their recorded sizes, checksums and tree counts. The files totaled 9,132,664 bytes and 1,849 events. The exact fresh two-file TChain and dataset consumed the same declared source membership. Source-scoped `(source, run, lumi, event)` witnesses established coverage. The aggregate admitted 152 events, held out 41, and matched 129 lanes plus signed shapes, counts, variances, axes and flows. Each source contained two controller roots.

| Scenario | Sources | Partitions | D artifacts | Valid reused | Recaptured | Physics |
|---|---:|---:|---:|---:|---:|---|
| Initial | 2 | 4 | 4 | 0 | 4 | Exact fresh |
| Shorten one range by one entry | 2 | 4 | 4 | 3 | 1 | Exact revised fresh |
| Corrupt then reimport one prepared source | 2 | 4 | 4 | 2 | 2 | Exact fresh |
| Disable JER globally | 2 | 4 | 4 | 0 | 4 | Exact 127-lane fresh |

Wrong-source leases, copied wrong-range/file products, overlapping ranges, stale grouped constituents, and corrupt input rejected. Global JER-off recapture took 56.96 CPU s including admission and publication on the four-member set. Coverage is complete for the declared set. Inclusive sample coverage remains unknown and normalization is deferred with its original sample basis.

The multi-file campaign restored in 19.74 s without developer paths or network. Its four range receipts referenced two distinct prepared-source attestation objects in the content-addressed archive. Restoration reimported both boxed source files, minted four verified local leases, verified archived D and replayed with both the archived and byte-identical rebuilt projector. Both banks and all event witnesses matched fresh. The closure qualifies source and lease restoration plus archive replay and projector rebuild. It does not rebuild the original capture worker.

## Transport policy

| Policy | Objects | Prior serial EOS wall | Opens or downloads | One-shard rewrite | 10% changed rewrite | Recommended use |
|---|---:|---:|---:|---:|---:|---|
| Per-partition TTree | 10 | 16.14 s | 10 | 1.00× | 1.00× | Active upstream repair and local storage |
| Two TTrees per archive | 5 | Not measured | 5 | 1.97× | 1.97× | Local tradeoff point |
| Five TTrees per archive | 2 | 5.60 s | 2 | 4.73× | 4.73× | Default opt-in EOS transport for repeated full-set reads |
| Ten TTrees per archive | 1 | 3.18 s | 1 | 9.26× | 9.26× | Explicit immutable or replay-heavy override at this size |

Ten percent is one changed leaf in this corpus. Two actual repaired leaves across the two five-member groups rewrote 5.32× their changed bytes in both the five- and ten-member layouts. Modeled half-set repairs over the observed partition sizes ranged from 1.00–2.15× for five, and 1.88–2.15× for ten. The local extraction prototype included digest validation and produced byte-identical transport archives to the prior EOS test. Size variation was small (7.3% coefficient of variation), so fixed counts suffice for this workload. No remote direct ZIP member access was needed. Physical ZIP manifests pin the scientific index and all ordered partition, product and row identities. They preserve one TTree per scientific partition. They can reuse unchanged group bytes across generations. New group-size measurements used local storage, with previous serial EOS timings retained as baseline.

## Evidence and scope

All large artifacts are outside Git under `/data/users/bkronhei/rdf-boundary-product-qualification`. The `source-reuse-dy` directory contains one imported 506 MB source, per-range leases, native and verified captures, and the checked publication. `source-reuse-native` contains the pinned, built V+jets worker and native factor benchmark. `shared-source-multifile` contains the two native catalogue files, sample and acceptance evidence, recovery outputs, workflow logs, and the sealed closure. The local transport builds and replacement metrics are under `prepared-source-qualification/transport-policy`. No EOS test was submitted in this pass. CMS was unchanged, no Git refs were pushed, and the prepared 10k Condor qualification was not run. UMD Hadoop/XRootD remains `BLOCKED_SITE_ACCESS`.
