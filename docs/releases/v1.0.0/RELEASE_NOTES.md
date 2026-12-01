# RDFAnalyzer v1.0.0

RDFAnalyzer v1.0.0 supports YAML-configured, typed analyses and Snakemake productions that run native ROOT workers under HTCondor. This release was qualified on the completed nine-era stitching and five-era Run 3 MET-trigger productions, and on stock worker deployment at UMD and CERN.

- **Production and data integrity.** Freeze the scientific source inventory before running. The CMS extension supplies catalogue, replica and readability evidence. The analysis decides whether incomplete samples are eligible. Core preserves the admitted inventory and verifies that accepted split/retry leaves cover it exactly.
- **Execution and recovery.** Resume the same sealed stage after a submission or verification interruption. Reuse accepted inputs after a merge interruption. Independent eras can overlap event processing and downstream work within configured site limits.
- **Deployment.** Stock workers stage local/transitive DSOs and required sidecars, verify the shared archive and check where their libraries resolve. A relocated installation can submit without the original build tree. CERN EOS production areas on lxplus select EosSubmit automatically when the request is unambiguous.
- **XRootD.** Adaptive rescue used alternate replicas in production. Hard failover retains candidates beyond the initial open shortlist. The cause of rare multi-hour read tails remains incompletely attributed.
- **Resources and statistics.** Typed resources preserve correction payload identity across reuse and publication. Portable statistical packages preserve scientific inputs and result identity. Stage receipts describe workflow execution. Runtime specifications describe backend and environment requirements. W50, Run 3 Rabbit fits and the V+jets handoff serve as qualified examples.
- **Observability.** Read-only status joins scheduler, controller and acceptance evidence. Use the production locator to inspect stages and split lineage. The status report still has incomplete timing attribution and safe-resume explanations.
- **Migration and performance.** Snakemake is the supported production workflow. LAW-era products remain readable where compatibility has been qualified. YAML is the current configuration path. Native C++17/ROOT remains the execution baseline. Muon workload-aware splitting is opt-in. It reduced bounded completion span without establishing a reduction in summed worker time. Semileptonic ttbar retains the conservative policy.

| Production oracle | Evidence | Unchanged re-entry |
|---|---|---|
| Stitching | Nine eras and 139,686 admitted files. Both passes and signed validation completed. The 2024 manifest kept 35 complete samples and all mandatory anchors after excluding two incomplete donors and quarantining 56 unreadable files. | No change in attempts across 18 batch stages |
| Run 3 MET trigger | Five eras, 60 standalone maps, five application payloads, 35 recipes and 30 portable Rabbit packages. Published-path native checks reproduced signed bins and stored sumw². High-recoil closure reproduced the authenticated historical ratios within approximately 4×10⁻⁸. The inherited excess remains a physics limitation. | Zero DAG rules |

The public source tree retains the supported examples and the files required by installation and tests. Dated qualification reports, replay harnesses and raw evidence are kept in the qualification archive.

CERN EosSubmit remains experimental. Remote `condor_history` timed out on successful canaries. Event logs, submission receipts and verified outputs allowed completion. Ordinary UMD stock Condor and relocated workers passed real-worker qualification. Standard CERN Condor remains applicable to ordinary job areas under the standard site environment.

[Install and deploy](INSTALLATION.md) · [Migrate an existing analysis](MIGRATION.md) · [Operate and recover a production](OPERATIONS.md) · [Exact source pins](SOURCE-PINS.json)
