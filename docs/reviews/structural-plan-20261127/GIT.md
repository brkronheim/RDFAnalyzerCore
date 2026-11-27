# Sources, worktrees and qualification ledger

All three changesets use the existing local `feature/observational-plan` branches. Each feature worktree started clean. No remote refs, live campaigns, or original analysis checkouts were modified by this implementation.

| Repository | Feature worktree | Starting commit | Implementation endpoint |
|---|---|---|---|
| RDFAnalyzerCore | `/tmp/rdf-plan-core` | `b28f7ddaf446bccb3f92fc1a8d0b9d32ba111f21` | `88d291c2b8` plus the subsequent qualification report commit |
| RDFAnalyzerCMS | `/tmp/rdf-plan-core/extensions/cms` | `8efce93b377c14bb57a8d6df3797cb8eb498272b` | `a53b42914702b85c06804ef22c5853a38f60afe4` |
| V+jets | `/tmp/rdf-plan-vjet` | `9673d1b93e93036f70323fa13b96caa5a3a2a31f` | `68c5b94faf2b4973640c46b699c3095eea070179` |

Core commits in construction order:

| Commit | Scope |
|---|---|
| `e8c7291026` | Native branch/producer scopes, provider operations, action/lane IDs and raw import regression tests |
| `d652f663e7` | Scoped booking for Core calibration, object, tagging and weight managers and transactional groups |
| `026dd65623` | ND histogram pretransport request qualification |
| `1b721c7e38` | CMS extension lock update |
| `fa18ca7784` | Synchronous basket reads on local plain TFile handles and two-file tests |
| `8773ea5cf9` | V1/v2 inspector, installer, tests and user guide |
| `cc0b089ee3` | Independent quantitative audit of previous coverage boundaries |
| `15380f255c` | Inspector display of unscoped actions and native hooks |
| `88d291c2b8` | Shared physical weight/reconstruction regression |

CMS commit `a53b429` changes JetEnergyScaleManager, JetVetoMapManager and MuonRochesterManager. V+jets commits `c5649bd` and `b1052c9` implement the joint route and collision guard. They touch the packet and joint histogram definitions, response writer, branch handoff in analysis/tag-probe/recoil/deferred paths and two native test files. Commit `68c5b94` adds `scripts/qualify_joint_plan.py` and instructions to `src/README.md`. Consumer code and qualification are independently versioned with the physics analysis. [Core inspector/format](../../OBSERVATIONAL_PLAN.md)

## Dirty composition

The original Core checkout stayed on `dev` at `53d56227a3a683829608a16789f7e083eebaee1a`. The recorded initial porcelain status had 30 modified tracked entries and 37 untracked entries, covering cache, retry/coverage, workflow and generated work. The initial tracked patch SHA-256 was `5e74055e53d25644eaff6405cecb51c328efca82beb78132fcb5ff1b2a8c963c`. During this work, two existing primary files changed independently (`rdfproduction/output_index.py` and `test_verified_outputs.py`). The later tracked patch SHA-256 was `b91239719e7ef5ffd1e4958454436da722de4e8da4acf9b0a149fc10b62709a3`. Neither patch was committed to the feature branches. The primary CMS checkout stayed at `fc9996895eea2229e34547f5431f43f6fa54bbc1` with clean tracked files. The primary V+jets checkout stayed at `18e2e1b839672a17dd0efcf8d0aa6d18a97eff88` with its untracked analysis products. [Original status](../observational-plan-20261127/evidence/core-start-status.txt)

The disposable integration copy `/tmp/rdf-dirty-plan-overlay.iCWw8K/src` combined the tracked primary work with Core `8773ea5cf9` and CMS `a53b429`. Nine files overlapped. Five composed automatically. Four needed both sides of a change retained: local input-cache policy plus the TFile guard, their documentation, the semantic-config exclusions in ProvenanceService, and independent verified-output tests. The later primary changes affected only Python. The composition passed the six targeted native suites (214 constituent cases), a separate failed-input worker regression, and 84 Python tests plus eight subtests. Its full DoubleMuon worker matched all archived ROOT products, took one loop and yielded the same records digest as the clean worker. The strict missing-file worker interrupted and the allowed-partial worker published the surviving coverage. [Composed source hashes](evidence/combined-sources.json) · [Combined native](evidence/combined-native-tests.txt) · [Failed input](evidence/combined-input-test.txt) · [Combined Python](evidence/combined-python-tests.txt) · [DoubleMuon receipt](evidence/combined-double.json)

## Clean tests and artifacts

The native Release build `/tmp/rdf-plan-build` ran 14 CTest suites covering analyzer context, systematics, ND histograms/configuration, input/cache, CMS infrastructure, corrections, weights and corrected objects. All 537 constituent Google Test cases passed. The clean Python selection passed 80 tests and five subtests before the final inspector-only changes. The final version passed 27 inspection/installation tests. The V+jets qualification drove both independently built workers and checked the real event IDs, winner records, migrations, packet positions and persisted bins. [Native results](evidence/native-tests.txt) · [Python selection](evidence/python-tests.txt) · [Final inspector/install tests](evidence/inspector-tests.txt) · [V+jets equivalence](evidence/vjet-equivalence.json)

The retained ROOT examples, raw sidecars, condensed proofs, metadata bundle and measurement receipts are under `evidence/`. The larger generated worker outputs, object files, benchmark executables, temporary profiled entry points, configs and logs remain in their isolated scratch directories. Main benchmark source/output paths are `/tmp/rdf-struct`, `/tmp/rdf-observe-workers/structural-final`, and `/tmp/rdf-observe-workers/vjet-plan-checked`. Timing commands and methodology are in the [performance report](PERFORMANCE.md). The [file-cache study](LOCAL-IO.md) records its unsuccessful configurations alongside the successful measurements.
