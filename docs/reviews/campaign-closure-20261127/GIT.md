# Development and restoration ledger

| Repository | Isolated worktree and branch | Start | Released code |
|---|---|---|---|
| RDFAnalyzerCore | `/tmp/rdfseal-core`, `feature/campaign-closure` | `0e61f12f24f476ddcd7bc28c47adea3e66c26d6b` | Native analysis at the starting revision; controller tooling at `f3676eb5e35fb6210002b12e0111780f67c52dab`. The subsequent Core report commit records the qualification. |
| RDFAnalyzerCMS | `/tmp/rdfseal-cms`, `feature/campaign-closure` | `c7972669819f2a31ad2429f3af024b33286de3df` | `4d6c4f5b4bfaa172f7141be1ae906999346aff28` |
| V+jets | `/tmp/rdfseal-vjet`, `feature/campaign-closure` | `e81b02dbad9db4f0dab76676ce4ddc4e8ed2bb83` | Native application at the starting revision; workflow at `35d88e7ba2591dc70215c05524fd8b1279b59a83` |

The native build deliberately uses the qualified v3 Core and consumer implementation. The CMS change passes the campaign-owned correction root to the existing recipe registry. The additional Core/V+jets source trees record the exact release/inspection/workflow tooling. The generated AGC worker and CMake entry point are separate embedded source files. Fourteen native Git trees, including initialized submodules and the nested CMS extension, and both additional tooling snapshots reconstruct without fetching. The native capture has no omitted gitlinks or dirty patches. The controller-only copy can omit unused native submodule worktrees; their required native snapshots are already in the native source set. Code that depends on untracked generated files must explicitly stage them.

### Commit ledger

- Core `a4af87f025` and `d86871e305` add the generic content-addressed seal/verify/restore module, tests, installation and self-contained bootstrap. `4d246f8172`, `cd4d7d3877` and `f3676eb5e3` add the release-specific qualification drivers and distinguish native and tooling source recovery. `cda5f2dfd9` adds real-object negative controls. `246a071751` adds the isolated runtime, source reconstruction and build qualification.
- CMS `4d6c4f5` adds the explicit correction-registry base, documents it and exercises it in native tests.
- V+jets `6f5bc88` and `2c0fa80` add staged DY inputs, worker execution and ROOT/plan oracles. `0f57454` adds the scientific workflow, bounded coverage, merge and reduction. `175be6d` makes reduction progress an owned output for retries. `35d88e7` verifies process and era interpretation and validates historical merge receipts after relocation.

No push. The existing `feature/observational-plan` worktrees remained separate. Original Core `/home/bkronhei/RDFAnalyzerCore` remained on `dev` at `53d56227a3a683829608a16789f7e083eebaee1a`, with 30 tracked changes and 37 untracked status entries. The binary diff against HEAD remained SHA-256 `b91239719e7ef5ffd1e4958454436da722de4e8da4acf9b0a149fc10b62709a3`. Original CMS was clean at `fc9996895eea2229e34547f5431f43f6fa54bbc1`. Original V+jets had 374 untracked status entries at `18e2e1b839672a17dd0efcf8d0aa6d18a97eff88`.

### Tests and build composition

The clean namespace exposes only the unpacked image's OS directories, individually named versioned software prefixes, the read-only recovered campaign, an empty HOME and private temporary directory, and the writable result directory. The host provides the kernel, CVMFS mounts and Bubblewrap. Original worktrees, original scratch, ambient Python packages, the mutable correction repository and external networking are unavailable to the workers. The host process first verifies the exact release package trees. This is same-machine namespace isolation. A geographically independent archival copy of the external OS/software distribution remains an operator responsibility.

Rebuild used GCC 11.5, `-O3 -DNDEBUG -std=gnu++17`, ROOT 6.40.04, CMake Release, the restored native sources, an explicitly staged generated model target and offline dependency resolution. The rebuilt worker run selects the rebuilt XrdAdaptor. Local replay uses the embedded qualified application binaries and libraries. Snakemake 9.27.2 and its Python distribution files are staged with a verified package inventory. [Build recipe and runtime evidence](../../../examples/campaign-closure/environment/README.md)

Focused tests run:

```sh
PYTHONPATH=core/python python3 -m unittest discover -s core/tests/python -p test_campaign_closure.py
python3 -m unittest discover -s scripts/campaign_runtime -p 'test_*.py'
# In V+jets with the compatible Core python/scripts and analysis aux on PYTHONPATH
python3 -m unittest discover -s workflows/campaign_closure -p 'test*.py'
```

These passed 5 generic closure, 4 source/runtime, and 7 consumer coverage/semantic tests. The native CMS year-configuration suite passed all 24 tests. Real workflow qualification is separate from these unit tests. The published capsule verified opposite feature-order, source, payload, model, data identity, normalization and coverage failure cases through byte verification, scientific comparisons or both. The audit independently checked 303,665 occupied normalized cells against the source ROOT bank. The third-party-style replay used a fresh transferred copy and `env -i`. [Independent findings](AUDIT.md)

### Publication, artifacts and replay

The fit endpoint is the actual three normalized MC banks and their interpretation inventory. The historical reference ROOTs, original leaf/merge receipts, normalization receipt and arrays all travel with the release. The package stores the local 506 MB input, so this demonstration has no external dataset-discovery dependency. Source packs, payloads, model files, configuration, Python packages, prepared feature rows and certified reference outputs are also archived. The top-level release ID covers the entire manifest, including role references and the checksum of the bootstrap. It supplies integrity; there is no signature.

Publication on this host used:

```sh
python3 examples/campaign-closure/describe_release.py /tmp/rdfseal/stage /tmp/rdfseal/description.json
PYTHONPATH=core/python python3 -m campaign_closure seal /tmp/rdfseal/stage /tmp/rdfseal/description.json /home/bkronhei/rdf-campaign-releases/qualification-20261127/campaign
```

The transport command, verification and the two restoration modes are in [the report](README.md). To repeat the object corruption tests, invoke `python3 examples/campaign-closure/adversarial_release.py CAMPAIGN RESULTS_JSON` with space for a disposable copy. Negative scientific controls use `python3 /campaign/workflow/adversarial_fit.py /campaign /work` inside a restored namespace. The model feature-order control generated a different, internally sealed model config that exchanged f0 and f1; the application executed and the scientific model verifier rejected the result.

The 695,245,102-byte directory was intentionally kept outside Git at `/home/bkronhei/rdf-campaign-releases/qualification-20261127/campaign`. It has 237 logical file references and 229 unique objects. The hash-verified manifest and small restored proof files are committed with this report. Fresh materializations live under `materialized-replay` and `materialized-rebuild` alongside the bundle. `/tmp/rdfseal-final-replay` and `/tmp/rdfseal-final-rebuild` retain complete outputs, individual stage logs and restored sources. Staging, independent controls and earlier dry runs remain in `/tmp/rdfseal`. These locations document the experiment and can be replaced with new directories when using the published capsule.
