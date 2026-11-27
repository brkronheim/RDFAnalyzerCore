# Real CMS worker benchmarks and observation overhead

## Previous results and fresh measurements

All rates are whole-worker input kHz. The November 25 scheduled-worker rates are the previous review's warm final-candidate medians. For the fresh old-versus-new comparison, we ran the archived final executables on the measurement host. Host and contention differences make the historical-to-fresh absolute rate unsuitable as a speedup estimate.

| Workload | Previous reported | Archived worker freshly run | Clean dev freshly run | Frozen local edits freshly run |
|---|---:|---:|---:|---:|
| DoubleMuon data, 2,315,223 events | 106.95 | 137.72 | 137.85 | 136.15 |
| Twelve-cut skim, 281,121 events | 24.90 | 36.95 | 37.18 | 36.80 |
| V+jets wide joint production, 281,121 events | 3.348 | 4.273 | 4.506 | 4.364 |

The first fresh pair comes from the `*-ab` cohort. The last column comes from the separate `*-dirty` cohorts. Compare paired values within the same cohort in the next table. The closure worker ran at 4.433 kHz opposite the local-edits build, reversing the apparent wide-job advantage from the first cohort. All trials are included. The data support neither a reproducible overall wide-worker improvement nor a new skim prefix gain since the previous final candidate. They preserve the earlier prefix improvement against its *pre*-prefix control.

| Cohort | Worker | n | Whole kHz | Wall s [min,max] | CPU s | Pre-loop / loop / post-loop wall s | Peak RSS MiB |
|---|---|---:|---:|---|---:|---|---:|
| double-ab | previous | 3 | 137.72 | 16.81 [16.79, 17.45] | 16.74 | — / — / — | 638 |
| double-ab | dev | 3 | 137.85 | 16.80 [16.66, 16.91] | 16.70 | — / — / — | 638 |
| skim-ab | previous | 3 | 36.95 | 7.61 [7.49, 18.41] | 7.56 | — / — / — | 740 |
| skim-ab | dev | 3 | 37.18 | 7.56 [7.55, 7.79] | 7.52 | — / — / — | 738 |
| wide-ab | previous | 3 | 4.27 | 65.79 [65.02, 71.18] | 64.57 | — / — / — | 927 |
| wide-ab | dev | 3 | 4.51 | 62.39 [61.70, 63.04] | 61.81 | — / — / — | 923 |
| double-dirty | dirty | 3 | 136.15 | 17.01 [16.90, 17.02] | 16.91 | 1.354 / 15.567 / 0.067 | 686 |
| double-dirty | dev | 3 | 137.06 | 16.89 [16.86, 16.94] | 16.81 | 1.331 / 15.511 / 0.051 | 634 |
| skim-dirty | dirty | 3 | 36.80 | 7.64 [7.63, 7.67] | 7.58 | 0.425 / 6.464 / 0.759 | 758 |
| skim-dirty | dev | 3 | 36.72 | 7.66 [7.63, 7.69] | 7.57 | 0.428 / 6.455 / 0.760 | 739 |
| wide-dirty | dirty | 3 | 4.36 | 64.42 [63.84, 65.69] | 63.90 | 9.860 / 54.089 / 0.452 | 926 |
| wide-dirty | previous | 3 | 4.43 | 63.41 [63.34, 65.10] | 63.03 | 9.797 / 53.545 / 0.439 | 927 |
| skim-off | dev | 4 | 28.92 | 10.52 [7.57, 15.07] | 7.54 | 0.444 / 9.024 / 1.083 | 740 |
| skim-off | plan_off | 4 | 28.08 | 11.27 [7.48, 15.27] | 7.47 | 0.631 / 9.593 / 0.939 | 740 |

All jobs used one RDF slot and local inputs. Release C++, GCC 11.5 and ROOT 6.40.04. Affinity for the old/clean cohorts was CPU 23 (DoubleMuon) or 18 (skim, wide). Dirty comparisons used 21/19/18 respectively, and the disabled-hook skim used 17. These logical CPUs are shared. The four-pair disabled-hook skim includes severe descheduling; CPU seconds support a much smaller difference than the wall-time range suggests. No trial was removed or classified as cold to improve the median. The cache was warm from reading and validating inputs. This test has no controlled cold-start, remote XRootD performance, reserved socket or PSS measurement. The XrdAdaptor reported zero remote opens on the local V+jets replay.

The archived closure ELF and its DSO were preserved together and launched through the archived loader wrapper. The original comparison harness and selection-prefix history came from the November 25 closure study. The clean/dirty builds use the same real analysis sources. The independent V+jets source revision was `18e2e1b839672a17dd0efcf8d0aa6d18a97eff88`. Source and executable identities for the historical closure are best represented by their archived binaries, not an inferred pristine commit. The active checkout's dirty snapshot is identified by its Git base and tracked patch digest in the main report. [Archived ELF, configuration and DSO identities](evidence/closure-worker-identities.json) · [File hashes](evidence/worker-inputs.sha256)

## Recorder cost

Full-process wall/CPU time includes startup and output. For DoubleMuon a scratch build added two steady-clock readings around graph construction in the real analysis translation unit. Constructor/setup and graph booking are subdivisions of the pre-loop interval. The ROOT phase probe measured pre-loop, loop and post-loop separately. The latter includes finalization, serialization and exit. V+jets uses an unmodified production translation unit with the custom action hook. MiB are per-child maximum RSS from wait4. DoubleMuon uses CPU 20 and V+jets uses 22. Each point comes from a fresh subprocess. Mode order rotates or reverses. The raw data include the two earlier pilot cohorts and each launch's ELF identity.

| Cohort | Mode | n | Wall s [min,max] | CPU s | Constructor / graph booking s | Pre / loop / post s | RSS MiB | JSON bytes (first trial) |
|---|---|---:|---|---:|---|---|---:|---:|
| modes-scope | disabled | 4 | 16.843 [16.61, 16.86] | 16.773 | 0.446 / 0.792 | 1.282 / 15.510 / 0.045 | 652 | 0 |
| modes-scope | summary | 4 | 16.784 [16.68, 16.91] | 16.713 | 0.441 / 0.780 | 1.263 / 15.477 / 0.044 | 658 | 310 |
| modes-scope | full | 4 | 16.731 [16.49, 16.90] | 16.656 | 0.471 / 0.765 | 1.277 / 15.429 / 0.042 | 666 | 26,334 |
| wide-modes | disabled | 2 | 63.690 [63.55, 63.83] | 63.148 | — / — | 9.655 / 53.604 / 0.431 | 928 | 0 |
| wide-modes | summary | 2 | 63.570 [63.37, 63.77] | 63.048 | — / — | 9.630 / 53.511 / 0.430 | 929 | 536 |
| wide-modes | full | 2 | 64.649 [64.07, 65.23] | 63.177 | — / — | 10.703 / 53.509 / 0.437 | 944 | 4,864,903 |
| modes-qualified | disabled | 4 | 16.818 [16.48, 23.22] | 16.742 | 0.455 / 0.786 | 1.284 / 15.447 / 0.045 | 643 | 0 |
| modes-qualified | summary | 4 | 16.844 [16.83, 16.89] | 16.772 | 0.451 / 0.805 | 1.303 / 15.496 / 0.045 | 638 | 512 |
| modes-qualified | full | 4 | 16.801 [16.73, 16.88] | 16.733 | 0.454 / 0.805 | 1.300 / 15.457 / 0.047 | 638 | 27,104 |

`disabled` is production's default. Summary writes counts and skips the detailed axis vectors and payload digests. Full mode retains a JSON record stream and a per-leaf product inventory. Its memory and output volume scale with bookings and label bindings even when the event-loop cost stays fixed. Scope and qualified cohorts refer to successive feature revisions identified by executable hash in the receipts. Different job paths can change JSON length; compare the measurements within each cohort. Neither producer evaluations nor JIT seconds can be inferred from booking counts or pre-loop time.

## Reproduction and physics oracle

Use the matching ROOT environment and native build. `scripts/benchmark_worker.py --help` describes the existing harness for interleaving executable/config pairs, collecting child resources and comparing products. The exact source configuration path/SHA-256, binary SHA-256 and per-launch results are in the receipts. Source configs are `double.yaml`, `skim.yaml` and the original `vjet-dy2-profile/base.yaml`. For wide workers run in the source configuration's 2022-preEE V+jets campaign bundle directory. The modes driver changed only output paths and observation settings. Historical absolute paths are retained for replay on the measurement machine.

`scripts/compare_worker_products.py` checks all saved skim branches when present, ND/sparse histogram coordinates, axes, physical contents, variance, entries and flow cells, and compatible physics metadata. ROOT file byte identities can change with output locations, new provenance and write time. All compared workers passed, including the full V+jets action-booking run against the archived worker. DoubleMuon did not save a skim, so its qualification covers histograms and counters rather than individual selected event IDs. The cross-framework model-output and candidate-identity check is documented in the separate AGC report. [All worker trials](evidence/worker-trials.json) · [Worker harness](../../../scripts/benchmark_worker.py) · [Product comparator](../../../scripts/compare_worker_products.py)
