# Gated real HTCondor control-plane qualification

The native fixture uses the same partition/attempt ledger and signed product and publication implementations as the controller scale study. Completion requires validated output returned by the schedd and exact signed reduction. Snakemake can depend on the finished publication manifest. The historical production worker submit files and ROOT merging remain independently supported.

The large profile prepares **10,000 logical ranges, 17 entries each** and at most 64 live attempts. Each submission contains at most 16 procs. Requests are 1 CPU, 128 MiB RAM, 8 MiB disk and 120 seconds running time per proc. The worker alternates +2 and −1 weights with a closed-form calculation and includes its actual attempt token in its returned single-bin product. One deliberately selected first attempt exits 42. Expected successful campaign totals are 10,001 jobs, 170,000 entries, sumw 85,000 and sumw2 425,000. Max two attempts per root. Stops refilling on permanent failure; already sent jobs can finish. A healthy poll refills up to four small clusters and reads a bounded queue projection and (only if missing) recent history projection. History examines at most 4,096 ads per query. Under heavy foreign history turnover, an old missing record can retain a slot until reconciled with documented terminal evidence. Do not interpret a query outage, aged-out history, or even two successful empty queries as proof that a job died.

Use an x86-64 Linux submit host with persistent **local** SQLite storage (WAL), executable scratch, SQLite and Python 3.9+, an HTCondor CLI with -scanlimit and -dry-run, an authorized explicit pool/schedd and worker /usr/bin/python3. The transferred stdlib-only worker needs no shared filesystem, proxy, ROOT or CVMFS. The small live cohort used HTCondor 25.0.15. Reserve at least 1 GiB locally and 105,000 free inodes to retain headroom through resume preflight. Preflight checks actual disk allocation, filesystem, execute permissions, token-owner binding, WRITE authorization, matching slot advertisement and exact worker bytes. Site quotas on concurrent jobs, transfer policy, site launch approval, worker interpreter and retention policy require confirmation with the facility. Use a site retaining history through controller downtime.

Expect a few KiB transferred per job and tens of MiB aggregate network plus scheduler protocol/queue overhead. The 4-proc corrected cohort transferred roughly 2 KiB executable per launch and returned about 300 bytes per accepted job, with worker wall accounting rounded to zero or one second. At one scheduled second per job this represents ~2.78 requested core-hours for 10,001 jobs; actual reservations include setup/teardown/holds. Absolute requested runtime ceiling for 20,000 attempts is ~667 core-hours if each ran 120 seconds; actual periodic enforcement has scheduler cadence. Peak requested concurrency is 64 CPUs, 8 GiB aggregate memory and 512 MiB aggregate execute disk. Budget 128 MiB controller memory; evidence is the controller-scale synthetic study and the small real cohort (~20 MiB), not a measured 10k real run.

## Prepare and inspect only

Copy the release archive to the chosen submit host (the parent qualification report supplies its SHA). Run these commands in one Bash session. The directory in /var/tmp must remain on the same submit host and must not be automatically purged during the test.

```bash
T=/var/tmp/rdf-condor-qual-$(id -un)
mkdir -p "$T"
tar -xzf rdf-condor-qualification.tar.gz -C "$T"
Q="$T/rdf-condor-qualification/examples/condor-scale/qualify.py"
R="$T/campaign-10k"
POOL=$(condor_config_val COLLECTOR_HOST)
SCHEDD=$(condor_status -schedd -direct "$(hostname -f)" -af Name)
python3 "$Q" prepare "$R" --size large --pool "$POOL" --schedd "$SCHEDD"
python3 "$Q" show-plan "$R"
python3 "$Q" preflight "$R"
python3 "$Q" dry-run "$R"
```

Confirm the single collector and schedd are the intended destination. If a site lists multiple collectors or uses a remote submit daemon, supply the facility-approved single pool and schedd during prepare. `dry-run` runs `condor_submit -dry-run` on a sample batch, writes the ads under the run directory and creates **zero new scheduler jobs**. Repeat decisions on the same fixed campaign state; a fresh prepare generates a new unique instance nonce.

## Explicit operator launch

The following command is reserved for future user execution at the selected site.

```bash
python3 "$Q" launch "$R" --confirm-large-condor-production --interval 15
```

Monitor via another shell on that same host, with Q and R set to the same values. The status summary reads the ledger; dispatch.jsonl has per-poll wall time, active peak, measured VmHWM, and cumulative queue/history/submit counts since that controller process started.

```bash
python3 "$Q" status "$R"
tail -3 "$R/dispatch.jsonl"
```

## Stop, abort, recover

```bash
python3 "$Q" stop "$R"
python3 "$Q" abort "$R"
python3 "$Q" resume "$R" --confirm-large-condor-production --interval 15
```

Copy the prepared config to independent retained storage before launch.

Use **stop** for graceful drain. It pauses new reservations while running work and returned files reconcile. Use **abort** for emergency removal of only the bound instance's jobs owned by the prepared owner on its exact pool and schedd. An abort request is durable if an external submit is in flight; repeat abort to poll the scoped removal if the controller is offline. Pending aborts survive transient empty queue views. Resume rechecks the abort before unpausing. The controller's native submit child inherits the dispatch lock. If the controller dies between native submission and its SQLite acknowledgement, the next process binds observed queue/history ClassAds to the durable attempt IDs. Missing evidence keeps the attempt active. For genuine lost scheduler state, the operator can supply an individual scheduler fence receipt after checking with the site; use `qualify.py resolve-missing --help` and pass `--fenced-attempt` and `--fence-evidence` on the original run. The command rechecks pinned queue/history and retains the decision in the attempt reason. None of these operations remove unrelated jobs.

## Verify and return evidence

```bash
python3 "$Q" verify "$R"
sha256sum "$R/return.tar.gz"
```

Expected marker: `REAL_CONDOR_FIXTURE_VERIFIED 10000 <index_id> .../return.tar.gz`. The return archive includes the prepared source revision/instance/worker hash, observed authorization, site and schedd, timing/query telemetry, per-attempt lineage including scheduler IDs, complete immutable indexed publication, and scientific qualification. The SQLite index includes compact deterministic product witnesses so the return can be reopened without access to the original output directory. A reported name/URL alone is insufficient evidence of acceptance. The recent poll logs rotate at 1 MiB and retain one previous segment. A constant-size SQLite counter table preserves incremental totals across rotation and normal restarts. A kill between external work and sampling can undercount diagnostic calls. Accepted attempt IDs and terminal records are independently retained. Peak RSS records cover only the Python controller. The return verifier requires the first range to have failed with actual exit 42 and to have a successful second attempt, checks each accepted exit status and recalculates per-leaf moments. The compact receipt is evidence of observed scheduler behavior at that site.


The receiving site can unpack this same trusted code archive and independently reopen the returned publication. Keep the original prepare-time config separately. Run the following after copying the return and config to the receiving site.

```bash
python3 "$Q" audit-return ./return.tar.gz --prepared-config ./prepared-config.json
```

The expected final line begins with `RETURNED_CONDOR_INDEX_VERIFIED` and contains the original instance and independently checked index identity. At 10k the synthetic qualification used approximately 13 MiB for the controller SQLite database and 18 MiB for one immutable publication. For the native fixture add approximately 39 MiB minimum for 10k small worker products on 4 KiB block storage; stdout/stderr inodes, scheduler event log, transient SQLite files, scratch and return archive also consume space. The 512 MiB allocation probe and five inodes per partition plus 1,024 spare at preflight allow these overheads. The submit spool and execute scratch are separate site resources.
