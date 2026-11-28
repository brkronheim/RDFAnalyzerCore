# Explicit V+jets persisted rows

This example qualifies a development artifact for the compact joint-response path. It uses the instrumented V+jets worker on one staged local DY input and the separately built native row projector. See the [qualification report](../../docs/reviews/persisted-boundaries-20261128/README.md) for timings, supported edits, and the recorded toolchain.

## Capture

Supply the sealed release stage, the native pilot worker and a fully resolved worker config in JSON/YAML form. Each capture uses a fresh directory and emits the exact executed config, ROOT outputs, full plan and capture-time receipt. Keep the native metadata alongside the rows for signed denominator and source coverage evidence.

```bash
python3 examples/persisted-boundaries/prepare_vjet_rows.py \
  --stage "$STAGE" --worker "$WORKER" --capture-config "$WORKER_CONFIG" \
  --run "$OUTPUT/capture" --output "$OUTPUT/attestation"
gzip -n -c "$OUTPUT/capture/plan.json" > "$OUTPUT/attestation/plan.json.gz"
```

The equivalent local workflow is `Capture.snakefile` with `worker`, `stage` and `worker_config` keys in the config. Its `capture` and `attestation` directories are the scientific products. Capture pre/post verification includes all source bytes in this prototype. The runtime is the pinned ROOT/CMS environment, with real staged library directories in its loader path.

## Explicit replay

Use the plan and evidence for the **requested** upstream state. The files generated at capture describe that state if all upstream identities remain the same. Validate a new request from its verified source, config, staging and executable evidence if any of those changed. The deterministic dependency key binds the immutable source scope and full executed closure. It is separate from the digest of the materialized rows.

```bash
PYTHONPATH=core/python python3 examples/persisted-boundaries/reuse_vjet_rows.py \
  --rows "$OUTPUT/capture/rows.root" --receipt "$OUTPUT/attestation/receipt.json" \
  --schema "$OUTPUT/attestation/schema.json" --labels "$OUTPUT/attestation/labels.txt" \
  --request-plan "$REQUEST_PLAN" --request-evidence "$REQUEST_EVIDENCE" \
  --projector "$PROJECTOR" --edit='2,1,1,*,3' --slots 1 \
  --target "$OUTPUT/fold3.root" --usage "$OUTPUT/fold3-reuse.json"
```

The Snakemake reuse DAG consumes the same evidence and current projection request. Supply the absolute `materialization`, `attestation`, `request_plan`, `request_evidence` and `projector` paths plus optional `slots` and `edit` in its JSON config. Request enough workflow cores for the chosen slot count.

```bash
PYTHONPATH=core/python snakemake --snakefile examples/persisted-boundaries/Snakefile \
  --directory "$OUTPUT/workflow" --configfile "$REUSE_CONFIG" --cores 1
```

The output directory is `products/<projection request digest>/` and contains the ROOT joint bank and its reuse receipt. Exact projected bytes, applied edit, projector digest and materialization identity are verified before reuse status is emitted. A closed release should retain the artifact, observed plan/metadata, capture receipt, expected dependency evidence and projection receipt together. The development cache can use shorter retention. A failed dependency match requires a new explicit capture or continuing from NanoAOD.
