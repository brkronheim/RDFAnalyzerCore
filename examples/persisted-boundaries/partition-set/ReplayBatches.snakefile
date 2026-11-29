"""Replay one accepted D sample in independently retriable terminal batches."""
from pathlib import Path
import sys

BASE = Path(workflow.basedir).resolve()
SOURCE_PYTHON = BASE.parents[2] / "core/python"
PYTHON = SOURCE_PYTHON if (SOURCE_PYTHON / "rdfproduction").is_dir() else BASE.parents[3] / "python"
if not (PYTHON / "rdfproduction" / "__init__.py").is_file():
    raise ValueError(f"Boundary D requires the Core SnakemakeController installation at {PYTHON}")
PYTHON = str(PYTHON)
sys.path.insert(0, PYTHON)
from rdfproduction import joint_rows, joint_rows_replay_batches as replay

INDEX = str(Path(config["index"]).resolve())
INDEX_ID = replay.stamp(config["index_id"])
ROOT = str(Path(config["products_root"]).resolve())
PROJECTOR = str(Path(config["projector"]).resolve())
PROJECTOR_ID = replay.stamp(config["projector_sha256"])
EDIT = config.get("edit", "")
SHARDS = int(config.get("max_shards", replay.DEFAULT_SHARDS))
TARGET = config.get("target_bytes", replay.DEFAULT_BYTES)
OUTPUT = str(Path(config["output"]).resolve())
PARTIALS = str(Path(config["partials"]).resolve())
PLAN = str(Path(config["plan"]).resolve())


rule all:
    input: OUTPUT


checkpoint plan_terminal_replay:
    input:
        index=INDEX + "/index.json",
        projector=PROJECTOR,
        members=INDEX + "/members.jsonl",
        labels=INDEX + "/labels.txt",
        schema=INDEX + "/schema.json",
        source_plan=[INDEX + "/controller-plan.json"] if (Path(INDEX) / "controller-plan.json").is_file() else [],
    output: protected(directory(PLAN))
    params:
        index=INDEX_ID,
        root=ROOT,
        projector=PROJECTOR_ID,
        edit=EDIT,
        shards=SHARDS,
        target=TARGET,
    run:
        replay.plan(INDEX, params.index, params.root, input.projector, params.edit, output[0],
                    expected_projector=params.projector, max_shards=params.shards, target_bytes=params.target)


def receipts(wildcards):
    planned = Path(checkpoints.plan_terminal_replay.get().output[0])
    spec = joint_rows.read(planned / "plan.json")
    return [f"{PARTIALS}/{group['batch_id']}" for group in spec["batches"]]


rule replay_batch:
    input: batch=PLAN + "/batches/{batch}.json"
    output: protected(directory(PARTIALS + "/{batch}"))
    wildcard_constraints: batch="[0-9a-f]{64}"
    params:
        interpreter=sys.executable,
        cli='import sys; sys.path.insert(0, sys.argv.pop(1)); from rdfproduction.joint_rows_replay_batches import main; main()',
        package=PYTHON,
        index=INDEX,
        root=ROOT,
        projector=PROJECTOR
    shell:
        "{params.interpreter:q} -c {params.cli:q} {params.package:q} task {params.index:q} {params.projector:q} {output:q} "
        "--batch-file {input.batch:q} --expect {wildcards.batch:q} --products-root {params.root:q}"


rule reduce_terminal_replay:
    input:
        partials=receipts,
        plan=PLAN
    output: protected(directory(OUTPUT))
    run:
        spec = joint_rows.read(Path(input.plan) / "plan.json")
        replay.reduce(input.plan, spec["plan_id"], INDEX, PROJECTOR, PARTIALS, output[0])
