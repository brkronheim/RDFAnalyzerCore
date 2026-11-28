"""Materialize the explicit pilot boundary from its native V+jets inputs."""
import json
from pathlib import Path

TEMPLATE = Path(config["worker_config"]).resolve()
STAGE = Path(config["stage"]).resolve()
WORKER = Path(config["worker"]).resolve()
CLI = Path(workflow.basedir) / "prepare_vjet_rows.py"
YAML = json.loads(TEMPLATE.read_text())
SOURCE = YAML["fileList"]
# Resource changes are attested by the worker wrapper. Listing the captured
# stage trees also makes their ordinary file changes visible to the DAG.
INPUTS = sorted(str(path) for folder in ("resources", "runtime", "environment")
                for path in (STAGE / folder).rglob("*") if path.is_file())
SLOTS = int(YAML.get("threads", 1))


rule capture:
    input:
        worker=str(WORKER),
        template=str(TEMPLATE),
        cli=str(CLI),
        source=SOURCE,
        assets=INPUTS,
    output:
        capture=directory("capture"),
        attestation=directory("attestation"),
    params:
        stage=str(STAGE),
        requested_slots=SLOTS,
    threads: SLOTS
    shell:
        "test {threads} -eq {params.requested_slots} && "
        "python3 {input.cli:q} --worker {input.worker:q} --stage {params.stage:q} "
        "--capture-config {input.template:q} --run {output.capture:q} --output {output.attestation:q}"
