# Boundary D qualification

Boundary D is release-ready as an opt-in product for the qualified V+jets joint-response path. TTree is the supported format. Use the [operator guide](../../../examples/persisted-boundaries/README.md) for the scope, product commands and workflow. Keep template banks for likelihood-only iteration. Retain the fresh NanoAOD worker for upstream edits.

## Product and trust chain

Capture leases the verified local prepared file descriptor and launches the actual worker. It binds the import receipt, independently pinned scope, native executable/runtime, settings, tracked resources, worker ROOT leaf, structural plan and the resulting TTree to one product ID. Verification recomputes the dependency closure. Current-request validation resolves live settings and resources before reuse. An archived replay takes an independent product ID and can run without the prepared source or upstream worker. Replay emits the projected joint bank and its own receipt.

The scope includes the input hash, tree, half-open range, era, sample and input authority. A single streamed import verifies the original bytes. The private local store is checked using the boot, mount and file identity, timestamps and permissions, and held open through execution. This assumes a trusted local filesystem and cooperating operators. Relocation or mutation requires re-import. The product binds coverage to the declared development scope rather than the full physical dataset. A released intermediate embeds the hashed scientific members and an exact replay recipe. Development products can be discarded and regenerated.

The plan resolves 129 DY lanes to 95 distinct reconstruction/selection producer tuples. TTbar has 69 lanes and 35 tuples. Both preserve explicit nominal, AbsoluteUp, jerUp and pileupUp routes. The joint rows carry lane weights already assembled by the worker. The qualified DY setup includes LHE scale lanes and no PDF member lanes. A workflow that requires PDF members must explicitly capture them through its ordinary execution configuration. A statistical prescription can be changed later at the merged template boundary when the requisite member histograms are retained.

## Economics

Local Rubin `/data` ext4, ROOT 6.40.04, x86-64 EL9, GNU C++ 11.5. One-slot DY measurements used CPU 27 for supported product timings. The native captures used the pinned parent build with Core `0e61f12f24f476ddcd7bc28c47adea3e66c26d6b` and CMS `4d6c4f5b4bfaa172f7141be1ae906999346aff28`, relinked with the V+jets terminal-row slice at `022071d726726af3078a4e4b9a648005c8f00dc5`. The capture receipt records the actual ELF digest. Separate native format runs used matched affinity within each trial pair. Times below are CPU seconds.

| Sample and representation | Row bytes | Capture with attestation | Verified terminal replay | Fresh worker | First winning replay count |
|---|---:|---:|---:|---:|---:|
| DY TTree, original pilot | 656,421 | 19.41 | 1.07 | 13.4–14.2 | 2 |
| DY TTree, prepared scope | 656,576 | 17.66 | 1.46 | 13.4–14.2 | 2 |
| DY TTree, first import charged | 656,576 | 20.46 | 1.46 | 13.4–14.2 | 2 |
| DY RNTuple, equivalent-cost estimate | 611,449 | ~17.60 | ~1.07 | 13.4–14.2 | 2 |
| TTbar TTree, prepared scope | 59,400 | 10.47 | 1.03 | ~8.05 | 2 |

DY's supported capture took 18.03 s wall and 835 MiB peak RSS. The same wrapper without prepared evidence took 18.35 s CPU and 18.64 s wall in a matched single legacy retest. The previous 19.41 s run charged 1,518,531,513 logical source bytes to three full-file hashes. The prepared capture charged zero. Its worker reported 12,952,674 ROOT read bytes including other ROOT inputs. Reading only the three source identity columns for 20,000 entries requested another 592,366 bytes. Import of the 506,177,171-byte source once cost 2.80 s CPU and 6.85 s wall. Three supported current-request holdout replays measured 1.43–1.49 s CPU and 2.80–3.04 s wall on an active host. Each retained 448 events and 53,220 fills. The median CPU includes validation and binding the current request.

TTbar was independently pinned as a 5,000-entry partial development sample. It admitted 169 physical keys with identical packets across one and four slots. The terminal holdout retained 42 keys and 2,828 fills. There were 20 negative input weights. Both AbsoluteUp and jerUp preserved one migration in and two migrations out. PileupUp reused nominal membership and the same reconstruction/selection tuple while consuming a different weight producer. One-slot axes, occupied cells, counts, signed sums and sumw2 matched exactly. Four-slot weighted reductions used relative tolerance `2e-13` and absolute tolerance `2e-8`; event packets, counts and axes were exact. At four slots 150 TTbar row tokens differed from source entry offsets. Physical tuple matching governs reuse.

The realistic DY sequence uses the previous matched full worker timings for its baseline and invalidating steps, and current verified captures and projections for the eligible steps.

| Strategy | Initial CPU | Four eligible edits CPU | Two invalidating edits CPU | Total CPU | Input reads before invalidations | Bytes written before invalidations |
|---|---:|---:|---:|---:|---|---:|
| Full recompute | 13.81 s | 54.79 s | 25.53 s | 94.12 s | 64.73 MB ROOT | 1.93 MB |
| Original pilot TTree | 19.41 s | 4.29 s | 25.53 s | 49.23 s | 15.70 MB ROOT plus 1,518.53 MB hash reads | 2.22 MB |
| Prepared TTree | 17.66 s | 5.76 s | 25.53 s | 48.95 s | 13.55 MB source and ROOT plus 2.74 MB row scans and local verification | 2.73 MB |
| Prepared TTree including first import | 20.46 s | 5.76 s | 25.53 s | 51.75 s | Above plus one 506.18 MB import | 508.91 MB including reusable input copy |

Loop time, snapshot, and validation work are separately recorded in the artifact logs. DY rebins, minimum-jet edit, lane/weight edit, negative-weight JER edit and event holdout all matched fresh native axes, signed contents, sumw2, flows and schema exactly.

## TTree and RNTuple

The isolated native format trial used the same five typed fields, exact packets and terminal oracle, ZSTD level 5, and paired runs. Direct capture rows and independent read probes are in `formats` under the evidence root.

| Sample | Format | 1-slot capture CPU | 1-slot full replay wall | 1-slot narrow scan wall | 4-requested-slot full wall | 1-slot full replay RSS | Direct 1-slot bytes |
|---|---|---:|---:|---:|---:|---:|---:|
| DY | TTree | 13.97 s | 0.650 s | 0.578 s | 0.393 s | 524 MiB | 656,624 |
| DY | RNTuple | 13.91 s | 0.253 s | 0.031 s | 0.293 s | 276 MiB | 611,449 |
| TTbar | TTree | 8.05 s | 0.610 s | 0.572 s | 0.341 s | 511 MiB | 59,365 |
| TTbar | RNTuple | 7.97 s | 0.211 s | 0.030 s | 0.246 s | 263 MiB | 76,339 |

The capture timings are whole native workers. Median post-loop CPU for DY was 0.269 and 0.242 s respectively. At four slots direct DY capture bytes reversed to 670,553 TTree and 702,564 RNTuple; TTbar became 75,341 and 96,957. Default probe files had one cluster and the requested four-slot reads used one active slot. Reclustering exercised all slots with 14 TTree versus 17 RNTuple DY clusters. Warm-cache tests showed zero physical disk reads. Eviction-advised trials were local and did not flush shared caches. One-lane replay still reads the packed fill vectors. Warm DY full loop syscall reads were about 661 versus 604 kB. These data establish a startup and RSS benefit at small sizes. They leave shared-storage throughput unqualified.

A physical 128-row DY window selected 15,342 fills and 9,407 occupied cells, with exact packets and response cells in both formats. Median one-slot warm wall was 0.643 s for TTree and 0.215 s for RNTuple. Loop read requests were 468,345 versus 604,499 B. In two eviction-advised trials physical reads were 479,232 versus 614,400 B. RNTuple kept the startup advantage while its default single cluster read more bytes for this window. The public RDF Range adapter rejected four-slot windows for both formats. Timings and parity are in `formats/window/result.json`.

Both readers projected common fields after an unused field was added and rejected missing required fill fields. Mixed-schema optional defaults succeeded with TTree. In the tested RNTuple RDF path they failed with exit 139 and 134 depending on file order. One fixed schema works through public `ROOT::RDF::FromRNTuple`. The economics estimate applies the measured native CPU difference to the same verification costs. The format experiment leaves the attestation and release interfaces on TTree.

## Invalidation and publication

| Change | D reuse | Evidence |
|---|---|---|
| Rebin, tighter stored cut, lane selection, weight edit or event fold | Yes | Exact native comparison |
| Plot style or statistical correlation | Yes | Downstream-only configuration is outside the upstream request. Histogram override retained the request match |
| JEC/JER bytes or nested electron-trigger payload | No | Both mutated byte locks rejected |
| Physical JER enablement or generator convention | No | Changed active settings rejected |
| Era, source locator or entry range | No | Prepared scope validation rejected |
| Worker/fitter implementation bytes | No | Changed executable identity rejected |
| Another sample's valid product | No | External product pin rejected |
| Corrupted rows or changed row schema | No | Member verification rejected |

The independent audit found an actual trigger recipe path outside its default asset directory that bypassed the original lock. A fresh worker confirmed that the change altered 66,063 signed weights. The product now follows that exact recipe reference and the re-test rejects it. The audit also changed a real worker configuration between Snakemake planning and execution. The workflow pin caused capture to fail before publishing. A valid product produced a no-op workflow. Corrupting a separate workflow copy produced a new sibling generation and retained the original damaged evidence.

## Sealed replay and ledger

The release `0abce8aeb143df23cb4e1f432cb7e444849971796270e5619341fca13350c12c` contains 36 file references. It includes the exact DY product and source scope evidence from parent campaign `be1c9889e3298cdcdc6eb2b5e34a707a1e56b3add196104cf7f22fc7c946ab0e`. A fresh Bubblewrap namespace mounted only the release, a writable output directory, the pinned EL9 image and nine pinned CVMFS software trees. The runtime verifier checked their content. The source development tree, original data and network were inaccessible to the replay. The restored reference joint bank matched the two fresh histograms including counts and signed variance exactly. Removing the archived TTree object failed verification with the missing member's name and digest. This qualification replays the released D artifact. Fresh NanoAOD execution is the independent reference and remains the recapture route.

Evidence is retained at `/data/users/bkronhei/rdf-boundary-product-qualification`. See `closure/restore.log`, `second-sample/REPORT.md`, `dy/capture-v1.log`, `adversarial/result.json`, `workflow/matched.log`, `workflow-regenerate/regenerated.log`, `iteration/parity.log` and `formats/FORMAT-STUDY.md`. The focused Python check passed 23 tests and 18 subtests. The periodic TTbar smoke benchmark passed its declared size and CPU guards with 10.50 s capture, 0.48 s verification, 1.04 s replay and 59,401 row bytes. The native public CMake target built and was used for both local and sealed replay. Large ROOT products, plans, staging, releases and benchmark logs are outside Git.

Core started at `8d2467f3e774e0e2f67cc8e286a78aca6aa119c5` in `/tmp/rdfproduct-core`. The prepared-input and product commits are `c054e019df`, `95a925227d`, `69b235a5e8` and `8aa809e5a3` on `feature/joint-row-product`. V+jets started at `022071d726726af3078a4e4b9a648005c8f00dc5` in `/tmp/rdfproduct-vjet`, with supported projector `c61f527ba6dd2f9b65ab29a74be61da80227a447` on the same branch name. The separate format and TTbar evidence branches are `feature/boundary-product-formats` at `77ea74f0b78cde8cb5f724e1e64f12e54e2713e1` and `feature/boundary-ttbar-qualification` at `a8386a1325ee79c764e08f7b70342fe4ef9d767d`. The CMS checkout at `fc9996895eea2229e34547f5431f43f6fa54bbc1` was unchanged. The original Core checkout at `53d56227a3a683829608a16789f7e083eebaee1a` had 30 modified tracked paths and 37 untracked status entries. The original V+jets checkout at `18e2e1b839672a17dd0efcf8d0aa6d18a97eff88` had untracked material. They were left in place.

The operator completed the [bounded Rubin local-storage qualification](UMD-results.md). All 26 workers passed the fresh joint-bank comparison across the 1, 4 and 8 worker ladder. The [launch plan](UMD.md) used local ext4. Hadoop, XRootD and Condor were outside this test.
