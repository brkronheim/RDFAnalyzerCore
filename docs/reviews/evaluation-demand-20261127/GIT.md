# Git, methodology and validation ledger

Work continued on the existing local `feature/observational-plan` branch in each of the three repositories. Each feature checkout started clean. The Core reference worker, previous structural plans, and the V+jets reference products were kept separately throughout.

| Repository | Worktree | Start | End |
|---|---|---|---|
| RDFAnalyzerCore | `/tmp/rdf-plan-core` | `881bbb42db0f8931e46f8f7ebb91eb63614dfb6d` | `bc13b7bd8d` plus this evidence/report commit |
| RDFAnalyzerCMS | `/tmp/rdf-plan-core/extensions/cms` | `a53b42914702b85c06804ef22c5853a38f60afe4` | same commit |
| V+jets | `/tmp/rdf-plan-vjet` | `68c5b94faf2b4973640c46b699c3095eea070179` | `81bdc48325b67557ac9c25410601b481188f3c8e` |

**Core commits.** `eaef19357f` adds the downstream producer-demand query and branch/role tests. `c335789187` validates that a displayed measurement matches its booking and slot totals. `3e7246099f` adds the typed measured Define, per-slot counter, completed-run inventory, separate provenance digest, tests and API instructions. `16226b49e7` records the timer calibration. `4b6962c331` and `bc13b7bd8d` qualify multi-file I/O and the four-slot DY worker. Core's implementation is in `MeasuredDefine.h`, `detail/EvaluationCounter.h`, `detail/DefineVariations.h`, `ObservationPlan.cc`, `ProvenanceService.cc` and the two `rdfplan` Python modules.

**V+jets commits.** `5e72690` makes the existing main, W and zero-lepton physical fits eligible for measurement. `81bdc48` adds the optional validation actions and `scripts/measure_top_demand.py`. The production booking points are in `src/analysis.cc`, `src/BackgroundStudy.cc` and `src/JointHistogram.h`; probe-only code lives in `src/JointDemandProbe.h`. No physics kernels, CMS payloads or production workflow definitions were changed.

**Original checkouts.** Primary Core remained on `dev` at `53d56227a3a683829608a16789f7e083eebaee1a` with 30 modified tracked files and 37 untracked entries. Its tracked diff SHA-256 remained `b91239719e7ef5ffd1e4958454436da722de4e8da4acf9b0a149fc10b62709a3`. Primary CMS remained at `fc9996895eea2229e34547f5431f43f6fa54bbc1`; the primary V+jets repository remained at `18e2e1b839672a17dd0efcf8d0aa6d18a97eff88` with its 374 untracked entries. This pass used the feature sources with the staged analysis configuration/assets. The secondary local-I/O work reused the previously frozen, guarded dirty-cache composition separately. No original dirty changes were imported or pushed.

## Reproduce the experiments

The native workers used the Release configuration in `/tmp/rdf-plan-build` with GCC 11.5.0, ROOT 6.40.04, and the staged CMS extension. The host was `hepcms-rubin.umd.edu` (Intel Xeon Gold 6326). Full single-slot DY controls used the local 281,121-entry production file and base config `/tmp/vjet-dy2-profile.pQNleD/base.yaml`. DoubleMuon used `/tmp/rdf-plan-perf.Q5256R/double.yaml`. Timing probes bracketed the ordinary ROOT loop; child CPU/RSS and process wall time were collected separately. Independent builds, same-binary measurements and golden checks each have a specific role; a single machine throughput figure is not used to attribute cost.

After sourcing `/tmp/rdf-release-coreonly-env.sh` and adding the feature Core's `core/python` and `scripts` to `PYTHONPATH`, the V+jets harness can replay the real demand checks. Each output must be a fresh directory.

```sh
v=/tmp/rdf-plan-vjet
worker=/tmp/rdf-demand-study/worker
cfg=/tmp/vjet-dy2-profile.pQNleD/base.yaml
bundle=/home/bkronhei/RDFAnalyzerCore/analyses/vjet-njetpt/run_cfg_run3_w50_nopdf_20261119/2022_preEE/bundle
taskset -c 22 python "$v/scripts/measure_top_demand.py" --worker "$worker" --config "$cfg" --bundle "$bundle" --output /tmp/demand-replay --mode production --reference /tmp/rdf-struct/bench-wide/0-disabled
```

Use `--mode scopes` for the eligible, sibling and union Counts, `--mode actions` for the nine added TH1Ds, `--mode reference-actions` for their uninstrumented oracle, and `--entry 238` (or 396/58) for one migration event. `--mode timed --all-main-states-from <qualified-plan>` selects the actual physical main family from the structural plan. The receipt records the command, affinity, binary fingerprint, timing and observed counters. [Worker receipts](evidence/qualification.json)

- `/tmp/rdf-demand-study` contains the linked consumer, native build recipes, the audited single-sink fixture and its baseline, one-entry migration runs, winners, ordinary and packed oracle products, and IMT diagnostics. The single-sink test executable omitted only the other two sinks to isolate intra-action behavior. That experimental executable and source variant are outside production. An extra duplicate all-family trial was stopped when the authoritative paired family run was already underway.
- `/tmp/rdf-demand-control` contains the primary CPU-21 nine-trial `cost.py` cohort, CPU-26 two-trial `family.py` study, interleaved CPU-20 `double.py` controls, and CPU-25 phase-restricted perf output. Exact run values, hashes and modes are in [worker trials](evidence/worker-trials.json), [DoubleMuon trials](evidence/double-control.json) and [profile data summary](evidence/profile.json). Both mode and timing comparisons used one binary per implementation. The CPU performance numbers describe this worker and host.
- `/tmp/rdf-demand-io` retains all 64 independent guarded six-file job configs, logs and the matched ordinary-reader relink. The report identifies actual filesystem, reader, cache settings, recorded transitions and failures. [I/O ledger](LOCAL-IO.md)
- The complete measured production sidecar and matching ROOT worker file under `evidence/` support an independent `rdfplan --metadata ... --demand p3641` query. The structural and runtime digests verify separately. Other raw builds, sampled stacks, ROOT outputs and configs were intentionally left in their isolated scratch directories. Only compact receipts and the replayable representative ROOT/plan pair are committed.

## Validation

The native SystematicPropagation suite passed 25 constituent cases, including independent actions, duplicate-name sibling scopes, two slots, an unused producer, unmatched selection, signed cancellation and migration. The final inspector/controller selection passed 31 Python tests. The ordinary ROOT sharing control was compiled independently with `g++ -O2 root-sharing.cxx $(root-config --cflags --libs)` and run with one and four slots. Independent review checked actual slot safety, selection/lifetime and digest validation, and verified that altered, missing and downgraded measurements fail a ROOT-bound query. The reader also rejects duplicate producer rows, inconsistent slot sums and mismatched identities in a standalone selected query. [Native receipt](evidence/native-tests.txt) · [Python receipt](evidence/python-tests.txt) · [Four-slot DY control including failed Range setup](evidence/vjet-imt.json)
