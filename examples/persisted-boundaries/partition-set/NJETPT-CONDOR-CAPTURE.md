# GATED HTCONDOR BOUNDARY-D CAPTURE QUALIFICATION

Use this gate for three or four executions at two active scheduler slots.
Every selected shard must have a verified local whole-source product and
a native log with 480–1,800 seconds of measured useful CPU. Prefer distinct
shards with the chosen target and common runtime. Repeating one exact
recipe is allowed when only one measured shard meets the target. Such a
trial samples slot turnover and operational timing for that recipe.
The generated plan gives the complete file/tree identities, source paths,
task pins and reference product identities for each execution.

The collector is `hepcms-ce2.privnet`. The advertised schedd Name and slot
Machine are `hepcms-rubin.privnet`. The worker verifies the OS hostname
`hepcms-rubin.umd.edu` and the prepared source leases. Each attempt requests one CPU, 3,000 MB
memory and 4,096 MiB starter scratch. Starter scratch does not hold NanoAOD.
A job opens the same already-prepared files directly on Rubin and publishes
into its private trial directory. No scheduler file transfer is configured.
Two outstanding intents is the active ceiling, including jobs waiting for
a match. The 2,700-second job-runtime limit and four-hour trial fence
bound the test. One automatic extra attempt may run after a terminal
nonzero exit. Queue absence, removal, and invalid scientific receipts do
not trigger retry.

The original prepared store binds file, inode, ownership, boot and mount
identity. The pilot needs the submitting user on Rubin with the same
mount namespace. Re-run offline preflight before launch, especially after
any host restart. A reboot or lease relocation requires verified re-import,
new receipts, and a new approval pin. The staged native runtime and exact
Core Python code also have to match. This same-host trial measures actual
matching and slot turnover. Fleet transfer, remote staging and pool-wide
capacity require a separate qualification. The older 10k controller gate
is unrelated.

Use a newly named directory under
`/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-target-scale/condor`.
Select at least three job triples, each consisting of the capture task JSON,
the exact local accepted product directory and the measured useful CPU
seconds from its native worker log. The offline smoke-only switch allows
testing the ads using the older short fixture. Such a plan cannot launch,
even with the exact token.

```bash
Q=/tmp/rdfproduct-rubin-gate/examples/persisted-boundaries/partition-set/qualify_njetpt_condor_capture.py
D=/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-target-scale/condor/rubin-privnet-pilot
P=/data/users/bkronhei/rdf-boundary-product-qualification
/usr/bin/python3 "$Q" prepare "$D" --runtime "$P/facility/runtime.json" \
  --job "$TASK1" "$REFERENCE1" "$USEFUL_CPU1" \
  --job "$TASK2" "$REFERENCE2" "$USEFUL_CPU2" \
  --job "$TASK3" "$REFERENCE3" "$USEFUL_CPU3"
ID=$(cat "$D/plan-id")
q() { local operation=$1; shift; /usr/bin/python3 "$Q" "$operation" "$D" --expect "$ID" "$@"; }
q preflight
q dry-run
q status
```

Use the actual runtime JSON from qualification if it differs from the
example. Preflight opens the exact prepared leases, checks the chosen
reference, verifies native dependencies and Python module hashes, and
checks available local disk. Dry-run uses HTCondor's local ClassAd
generation. Both commands consume zero shared-cluster jobs.

Launch only after user approval of this exact plan token.

```bash
q launch --approve "RUN-HTCONDOR-BOUNDARY-D-CAPTURE/$ID"
```

The token is checked before any live scheduler query. Launch then verifies
the pinned schedd and finds compatible published Rubin slots. A compatible
advertisement does not establish immediate slot availability. Status is
recorded locally. Use `q status` and inspect the per-attempt `events.log`,
`stdout.txt`, `stderr.txt` and `receipt.json`. Event and ClassAd evidence
includes initial queue and execute times, runtime and scheduler CPU, native
and useful CPU, RSS, logical ROOT bytes, eviction or holds, optional retry,
worker identity, slot overlap and output publication timing. Each successful
worker verifies its product, including exact decoded physical row and
dependency identity, against the sealed local reference. A run with no
natural worker failure leaves the live retry path unexercised.

```bash
q status
q stop
q abort
q drain
```

`stop` freezes dispatch and drains active jobs. `abort` also removes jobs
matching only the pinned owner and unique run ClassAd. If the launcher
exits with terminal state outstanding, `drain` reconciles without dispatch.
Keep the run state and locks until terminal observations are recorded.
Use the folder-local evidence archive and its checksum before removing the
trial's large products. Cleanup verifies the archive hash and refuses
symbolic or nonterminal paths.

```bash
q package | tee "$D/evidence.sha256"
sha256sum -c "$D/evidence.sha256"
read -r DIGEST ARCHIVE < "$D/evidence.sha256"
q cleanup --sha256 "$DIGEST"
```

Success markers are `HTCONDOR_BOUNDARY_D_CAPTURE_VERIFIED` and
`HTCONDOR_BOUNDARY_D_CAPTURE_OUTPUTS_CLEANED`.

HTCONDOR_BOUNDARY_D_CAPTURE_QUALIFICATION = PREPARED_NOT_RUN
