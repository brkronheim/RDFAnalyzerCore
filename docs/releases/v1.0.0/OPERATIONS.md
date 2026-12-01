# Production operations

Use the locator emitted by the pinned analysis. A locator references receipts, indices, state and rule dependencies. It can be inspected read-only.

```bash
python -m rdfproduction production-status production-locator.json --live
python -m rdfproduction explain production-locator.json --stage 2024/derivation
python -m rdfproduction explain production-locator.json --stage 2024/derivation --partition DATA_Muon_2024 6
python -m rdfproduction explain production-locator.json --stage publication --offline
python -m rdfproduction critical-path production-locator.json --format json
python -m rdfproduction partition-stats production-locator.json --stage 2024/derivation
```

Use actual stage and sample names from your locator. Use `--offline` to read retained records without querying Condor. Logical partitions are the controller's units of input coverage. Scheduler cluster and ProcId identify attempts. A retry can have ProcId zero for a nonzero logical slot. Split leaves replace the parent only when their coverage and outputs authenticate.

After interruption, confirm the old driver has stopped and retain the original spec and state directory. Reinvoke the same documented Snakemake target or, for a directly managed single stage, `python -m rdfproduction execute production.yaml --output-index output-index.json`. A submission interrupted after acknowledgement reconciles scheduler evidence with the journal. If acceptance remains unresolved, inspect the named schedd and receipt before retrying. A verifier interruption can reuse finished valid worker outputs. After merge interruption, recover the downstream stage with the accepted input index. An authenticated index does not need to be rebuilt because its consumer failed. Use the analysis's normal publication gate and identical inputs for the unchanged re-entry check.

Observability and safe-resume explanation remain partial. Some old records carry inferred timing, history can be unavailable and unresolved intents can require operator inspection. A missing query result does not establish that nothing was submitted. Read the named schedd, event logs, journal and accepted index together when evidence is incomplete.

For a published correction on the production host, set `RDF_ORACLE` to the release directory listed in the public release seal. Authenticate the bundle before inspecting the index.

```bash
python - "$RDF_ORACLE" <<'PY'
import json
import sys
from pathlib import Path
from run_bundle import verify_bundle

release = Path(sys.argv[1])
verified = verify_bundle(release)
print(verified["bundle_id"])
index = json.loads((release / "release-index.json").read_text())
for name, path in sorted(index["corrections"].items()):
    print(name, path)
PY
```

Use the index and the pinned analysis consumer for exact era and recipe selection. See [production observability](../../PRODUCTION_OBSERVABILITY.md) for locator construction and authority boundaries.
