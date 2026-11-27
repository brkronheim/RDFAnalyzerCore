# Git and validation ledger

All three feature checkouts started clean on their existing local `feature/observational-plan` branches. All worker links use release objects from the preceding evaluation-count pass with the explicitly identified replacements. The analysis config and correction bundle come from the staged V+jets campaign. No primary-checkout source edits were imported for these trials.

| Repository | Feature checkout | Starting revision | Changes in this study |
|---|---|---|---|
| Core | `/tmp/rdf-plan-core` | `2313f40e81400e78fcccedd6059fba0bfd3f4331` | Exact reader diagnostic, fixture and study evidence |
| CMS | `/tmp/rdf-plan-core/extensions/cms` | `a53b42914702b85c06804ef22c5853a38f60afe4` | Same revision at completion |
| V+jets | `/tmp/rdf-plan-vjet` | `81bdc48325b67557ac9c25410601b481188f3c8e` | Same revision at completion |

Core's `5171f4e86f` adds the compile-time-only diagnostic and native fixture; `83ba0263a2` publishes the stock and 1/4-slot census; `8d650e7fc1` qualifies ordinary and specialized reader ablations; `93f2bc6c4b` separates direct packed retrieval from ordinary action and upstream physics demand. `acdc42eb88` publishes the instruction profiles and complete compressed native edges. `dbafb54240` qualifies the per-sample negative control. The closing report commit records the warm calibration and promotion decision. Use `git log --oneline 2313f40e81..feature/observational-plan` for the complete local record. No branch was pushed.

The original Core checkout was on `dev` at `53d56227a3a683829608a16789f7e083eebaee1a`, with 30 modified tracked paths and 37 untracked entries. Its `git diff HEAD --binary` SHA-256 was `b91239719e7ef5ffd1e4958454436da722de4e8da4acf9b0a149fc10b62709a3`. The primary CMS checkout was clean at `fc9996895eea2229e34547f5431f43f6fa54bbc1`. The primary V+jets checkout was at `18e2e1b839672a17dd0efcf8d0aa6d18a97eff88` with 374 untracked entries. The scratch binaries, instrumentation builds, profiles, generated ROOT products and experimental source copies are under `/tmp/rdf-reader-study`. The warm-reader amplifier, direct-sample prototype and stock counting twin were built in distinct directories without replacing a release binary. [Input and build identities](evidence/ablation.json) · [Starting integration](../evaluation-demand-20261127/GIT.md)

## Validation

* Complete one-slot DY stock and current runs, with the original worker as the physics oracle. Full-plan comparison checked ROOT metadata binding, identical structural records and selected producer counters. The migration qualification used the frozen winner/jet-index and signed-weight oracle with two JES plus one JER migration. Whole-process worker statistics, release symbols, ELF hashes, input file and all raw timings appear in the ablation ledger. [Worker controls](ABLATION.md)
* The separate exact reader census covered current, unconditional-update stock and four-slot workers. Counts were checked per native producer and enclosing context. One-slot histograms and counters matched exactly. Four-slot reduction checked occupied coordinates, counts and signed counters exactly and weighted cells within reference statistical-error tolerances. A separate eight-file test included repeated input ports, independent actions, signed sums and slot accounting. Byte-identical disabled objects establish absence of added release hot-path instructions. [Counter build and native regression test](../../../core/root_compat/README.md) · [Counts](evidence/reader-counts.json)
* Six action controls ran with and without reader diagnostics. The crossed-CPU release timings and exact demanded-value differences are preserved in the packed-control report. DoubleMuon used one RDF loop and checked the output and metadata binding. [Action qualification](PACKED.md) · [DoubleMuon and main timing controls](ABLATION.md)
* The fresh profiled workers passed the full product oracle. Loop stack and offset aggregation was independently replayed for the matched executable. Uncompressing the archived native TSVs reproduced their original byte-level digests. The archived reference plan's entire records array equaled the measured run's. All **24** tests in `core/tests/python/test_rdfplan.py` and `test_rdfplan_structural.py` passed. [Instruction breakdown](PROFILE.md) · [Corresponding structural plan](../evaluation-demand-20261127/evidence/production-plan.json.gz)
* The per-sample prototype was checked on the full one-slot worker, on four slots and against varying-file sample metadata. The eight-file fixture ran once for each combination of one/four slots and off/on, with 1,024 per-entry comparisons, signed sum 2,304 and sum of squares 65,280 in each run. Independent review checked callback/slot ownership, conditional ABI assumptions, counter lifetime and the limits of the warm probe. [Experimental qualification](EXPERIMENT.md)

## Reproduction

The host was `hepcms-rubin.umd.edu`, Intel Xeon Gold 6326, GCC 11.5.0, ROOT 6.40.04, Release build `/tmp/rdf-plan-build`. The real local DY file has 281,121 entries, SHA-256 `07976e27b0bb2d4c5a6af468c83cafbb712e423354057bd4c276a7e42b67a0c1`. CPU pinning controls migration but cannot reserve the machine, isolate LLC/NUMA traffic or fix clock frequency.

```sh
source /tmp/rdf-release-coreonly-env.sh
cd /tmp/rdf-plan-core
export PYTHONPATH="$PWD/core/python:$PWD/scripts:$PYTHONPATH"
python -m pytest -q core/tests/python/test_rdfplan.py core/tests/python/test_rdfplan_structural.py
d=docs/reviews/reader-retrieval-20261127
p=/tmp/rdf-reader-study/profile/current-matched
python "$d/summarize_loop_profile.py" "$p/perf.data" "$p/worker.log" \
  --perf /cvmfs/sft.cern.ch/lcg/releases/perf/20250408-3f8c9/x86_64-el9-gcc14fp-opt/bin/perf
```

The compile/link recipe for the instrumented twin, exact CLI for the action controls, stock-reader build and matched timing sequence are in the linked reports. The compressed native node and edge TSVs plus their reference plan support subsequent per-producer queries without rebuilding the worker. Raw perf.data, large ROOT outputs, private assembly/disassembly, object files and unsuccessful optimization sources remain external to Git.
