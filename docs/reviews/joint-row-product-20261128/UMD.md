# GATED UMD FACILITY QUALIFICATION

The measured uncertainty is contention under concurrent analysis access. Both formats already matched the same physics locally. The proposed first site test compares fresh NanoAOD and the supported TTree product on Rubin's local `/data` ext4 device `/dev/mapper/rubin-rubin`. Each arm performs the same verified one-slot event holdout. The experiment stays on that device. It makes no XRootD requests and uses no scheduler. Hadoop throughput and remote caching are separate unqualified questions.

- The source is `/data/users/bkronhei/rdf-boundary-product-qualification/dy/store/input.root`, exactly 506,177,171 B. Every fresh worker requests the same 20,000-entry range. The prepared store is reused.
- The supported row file is `/data/users/bkronhei/rdf-boundary-product-qualification/dy/product-v1/native/rows.root`, exactly 656,576 B. The product's manifest and scientific members total 1,772,078 B. The comparable one-slot RNTuple direct capture measured 611,449 B and is outside this qualification.
- One cohort per arm at 1, 4 and 8 simultaneous workers makes 13 fresh and 13 replay jobs. Each uses a distinct physical CPU core and one slot. The local pilots suggest about 200 s total CPU. Allow 10 GiB of available RAM and 2 GiB of free disk space in preflight. Workers have a 90 s deadline.
- The fresh ROOT reader requested around 12.95 MB per worker in the local oracle, about 168 MB across 13 runs. Full source size times 13 is 6.58 GB for capacity planning. TTree replay requested about 0.687 MB per worker in ROOT, or 8.9 MB across 13 jobs, plus local member verification. Expected new ROOT output is about 6.1 MB, with logs and receipts under a 10 MB total estimate. Shared page-cache warmth may reduce device reads. The controller reports observed ROOT bytes and timing, without cache flushing.
- Runtime uses the exact local EL9 and ROOT 6.40.04 setup, prepared lease, staged assets and worker. Preflight checks host, device, capacity, number of physical cores, source size, lease, and pinned program/config/reference identities. Every completed cohort is compared to the independent fresh bank. Temporary paths are confined to the selected run directory.

## Setup

```bash
set -euo pipefail
P=/data/users/bkronhei/rdf-boundary-product-qualification
F="$P/facility"
Q=/tmp/rdfproduct-core/examples/persisted-boundaries/qualify_local_storage.py
PLAN=ea622ac8b1036321425a11869cb8b6ce4fb2a9aebc6e9893e475ce1cbe8813e9
```

The prepared plan is `"$F/plan.json"`. The following optional preparation command writes a fresh, equivalent inspectable plan without starting any workers.

```bash
draft=$(mktemp -d "$F/prepare.XXXXXX")
/usr/bin/python3 "$F/env.py" python3 "$Q" prepare \
  --request "$P/dy/request.json" --product "$P/dy/product-v1" \
  --projector "$P/closure/staging/projector" \
  --reference "$P/closure/staging/reference/holdout.root" \
  --comparator "$P/closure/staging/python/compare_worker_products.py" \
  --runtime "$F/runtime.json" --plan "$draft/plan.json"
cmp "$F/plan.json" "$draft/plan.json"
```

Run this dry preflight. It takes a prepared lease for inspection and starts no workers.

```bash
/usr/bin/python3 "$F/env.py" python3 "$Q" preflight --plan "$F/plan.json" --work "$F/run"
```

After explicit user approval, this foreground command starts the test. It requires a fresh output directory and the exact approval token. A completed run prints `UMD_LOCAL_DATA_VERIFIED`.

```bash
/usr/bin/python3 "$F/env.py" python3 "$Q" launch --plan "$F/plan.json" --work "$F/run" \
  --approve "RUN-LOCAL-UMD/$PLAN"
```

## Monitor, stop and retain evidence

```bash
watch -n 2 "cat '$F/run/runner.json' '$F/run/report.json' 2>/dev/null"
```

For a graceful stop, wait until the runner receipt exists, then mark the run. The active cohort can finish.

```bash
test -f "$F/run/runner.json" && touch "$F/run/STOP"
```

For an emergency abort use Ctrl-C in the launch terminal, or run this scoped command from another terminal. The runner signals its own active process groups and records the outcome.

```bash
/usr/bin/python3 - "$F/run" "$Q" <<'PY'
import json, os, signal, sys
from pathlib import Path
run, script = map(Path, sys.argv[1:])
incident = json.loads((run / "runner.json").read_text())
pid = incident["pid"]
cmd = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
if os.fsencode(run) not in cmd or os.fsencode(script) not in cmd or b"launch" not in cmd:
    raise SystemExit("The recorded PID is not this qualification launcher")
os.kill(pid, signal.SIGTERM)
PY
```

After exit, archive the summary and individual logs. Remove only the generated raw work directory when the evidence has been retained.

```bash
test -f "$F/run/report.json" && test ! -e "$F/run/runner.json"
(
  cd "$F/run"
  { printf 'report.json\0'; find raw -type f \( -name worker.log -o -name time.txt \) -print0; } |
    tar -czf "$F/umd-local-results.tar.gz" --null -T -
)
sha256sum "$F/umd-local-results.tar.gz"
test -s "$F/umd-local-results.tar.gz" && rm -r -- "$F/run/raw"
```

The operator completed this exact plan. See the [verified results](UMD-results.md).

UMD_FACILITY_QUALIFICATION = UMD_LOCAL_DATA_VERIFIED
