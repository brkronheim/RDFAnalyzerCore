# Git and validation ledger

All edits were made in the existing dedicated local `feature/observational-plan` branches. The three feature worktrees started clean. No push was performed.

| Repository | Feature worktree | Start | Qualified revision |
|---|---|---|---|
| Core | `/tmp/rdf-plan-core` | `5081fc450fae54ef285e6224b50e4f6488875b82` | Implementation through `f8bb1ad59d` and model qualification `e160fceb04`; report/evidence commit follows. |
| CMS | `/tmp/rdf-plan-core/extensions/cms` | `a53b42914702b85c06804ef22c5853a38f60afe4` | `c7972669819f2a31ad2429f3af024b33286de3df` |
| V+jets | `/tmp/rdf-plan-vjet` | `81bdc48325b67557ac9c25410601b481188f3c8e` | `e81b02dbad9db4f0dab76676ce4ddc4e8ed2bb83` |

**Baseline and user checkouts.** Detached clean reference worktrees are `/tmp/rdf-contract/legacy-core` and `/tmp/rdf-contract/legacy-vjet`. The original Core checkout stayed on `dev`, `53d56227a3a683829608a16789f7e083eebaee1a`, with 30 tracked changes and 37 untracked status entries. Its binary diff against HEAD remained SHA-256 `b91239719e7ef5ffd1e4958454436da722de4e8da4acf9b0a149fc10b62709a3`. Original CMS was clean at `fc9996895eea2229e34547f5431f43f6fa54bbc1`. Original V+jets stayed at `18e2e1b839672a17dd0efcf8d0aa6d18a97eff88` with 374 untracked status entries. The production configuration bundle and local cached input in these checkouts were read-only inputs to the qualification.

## Commits and main files

| Repository | Commits | Change |
|---|---|---|
| Core | `50b5dfff88`, `603d34fe75` | Product decisions, DoubleMuon migration, typed booking, measured producer option, branch filters and action ownership. Public headers under `core/interface`. |
| Core | `0af4dcfdf9`, `ec93e906b0` | Python Stage and compiled/native producer bookings, histogram branches, v1–v3 reader and author guide. |
| Core | `7239af85ed`, `941844b99a`, `baa06a6502`, `0a58600a32`, `f8bb1ad59d` | Leaf counters, source/denominator checks, release coverage policy, normalization inspector, tests and receipts. |
| Core | `1ba887b156`, `428a461ffd`, `bdf507aaaa`, `8249b24532` | Scoped model/decision queries, labeled ordinary histograms, readable cuts, weight-only example, ROOT run-summary binding. |
| Core | `1390ff5f61`, `820a1df6c4`, `e160fceb04` | Managed FastForest loading, physical feature and gate operands, immutable model access, bundle verification, AGC qualification, lightweight inspector installation. |
| CMS | `c797266981` | Make the actual NanoAOD jet-ID booking carry its recipe decision. |
| V+jets | `524f91d`, `21fdddf`, `e81b02d` | Typed jet/fit/weight bookings and packed sink, actual Runs normalization and stage, qualified post-job response reduction. |

## Worker builds and timings

The native toolchain used ROOT 6.40.04 (CVMFS AlmaLinux 9 x86-64 gcc115 build), GCC 11.5 and the existing optimized build flags. SHA-256 of the local input was `07976e27b0bb2d4c5a6af468c83cafbb712e423354057bd4c276a7e42b67a0c1` for DY and `996593a0908048ded7ee998ad149977c504f87f0bc4e28368c99a32e77074259` for DoubleMuon. The prepared 2022 preEE bundle ID was `e8489db3aaaff68ba904a26e91ac62485c07b25d1e5b8f71a720c6a68075d525`.

The guard compared the two application versions during development. It compiled the baseline and migrated entry points under identical flags and placed monotonic timestamps around the actual Analyzer constructor and analysis booking. The DY worker reused the frozen demand-study link recipe, rebuilding the changed V+jets translation units and changed Core/CMS objects for the migrated arm. DoubleMuon used its CMake compilation database. Both shared the previous phase probe, CPU affinity per workload, local input, cache policy and one slot. Comparisons used previously qualified native ROOT products. Rows preserve the timed ELF hashes and each trial. Later interface tightening, reader fixes and the finalization-only run summary were qualified separately using final-source rebuilds. The timing numbers describe the instrumented development binaries.

Key local commands and paths, after sourcing `/tmp/rdf-release-coreonly-env.sh` and placing the feature checkout's `core/python` and `scripts` on `PYTHONPATH`:

```sh
taskset -c 20 python /tmp/rdf-contract/bench.py wide
taskset -c 19 python /tmp/rdf-contract/bench.py double
python /tmp/rdf-plan-vjet/scripts/qualify_joint_plan.py \
  --reference /tmp/rdf-contract/build/old-wide --worker /tmp/rdf-contract/build/wide \
  --config /tmp/vjet-dy2-profile.pQNleD/base.yaml \
  --bundle /home/bkronhei/RDFAnalyzerCore/analyses/vjet-njetpt/run_cfg_run3_w50_nopdf_20261119/2022_preEE/bundle \
  --output /tmp/rdf-contract/oracle
cmake --build /tmp/rdf-plan-build -j8 --target cms_doublemu_analysis testBDTManager testCmsInfrastructure testSystematicPropagation
taskset -c 20 python /tmp/rdf-contract/qualify_final.py
```

Scripts create fresh result directories. Choose new output paths for a replay. The final rebuild linked the actual current Core, plugins and CMS archives, the real V+jets application and its affected helpers, and unchanged consumer objects under the same link recipe. The native CMake-built DoubleMuon and this final DY binary each ran and matched the timed reference products. Their original external plan bytes and leaf binding are in `evidence/`. The final DY reducer qualification compared every NPZ array to the legacy implementation on the same new ROOT file. [Final reduction](evidence/final-dy-reduction.json)

## Other validation

- Release-native test executables passed 26 systematic propagation tests, 27 BDT tests and all 60 CMS infrastructure tests. Three focused CounterService tests passed. The Python/native authoring suite exercised real Python histogram and compiled expression booking. Optional backends unavailable in that run retained their skips.
- Normalization, manifests, verified outputs, downstream release and related Python tests passed 127 tests and five subtests. The additional partial-acceptance test exercised a produced datacard receipt. Focused plan/model/normalization tests passed 36 after the independent inspector fixes. Counts refer to overlapping suites.
- The standalone language-free CMake controller was configured and installed with `cmake --install /tmp/rdf-contract/controller --component PythonController --prefix /tmp/rdf-contract/install`. From outside the checkout, the installed inspector verified the DY receipt and resolved one exact fold and 20 ordered inputs from the real paired model plan and staged bundle.
- The independent reviewer exercised the documentation, normalization, model attribution, payload query and label selection. Regressions cover a downstream projected model, mixed use of the full vector and a projection, a mismatched generator source, a tampered schema/loop header, and a directly booked Python histogram variation.

## Local artifacts kept outside Git

The performance workers, object files, generated compiler/link command lines, timed ROOT outputs and logs remain under `/tmp/rdf-contract`. Final ROOT outputs, NPZs and original receipts are under `/tmp/rdf-contract/release`. The large DY ROOT/NPZ products are retained locally; their digests, qualified values, native compressed plan and routes are committed. `/tmp/rdf-contract-bdt` holds the real model bundle, native tests and candidate-row inputs. `/tmp/rdf-major-norm` holds the real range/merge/Runs controls. `/tmp/rdf-analyst-run.dGUFuX` holds the independent author's ROOT output. Native build products remain under `/tmp/rdf-plan-build`. The frozen AGC model bytes already exist in the source benchmark corpus. No production campaign or archive upload was started.

The pass discarded a public free-form resource-metadata parameter in favor of a resource-owning adapter. The measured use cases require no purity declaration. Arbitrary C++ operations can continue to run through the legacy/opaque path.
