"""Build whole-source D shards from approved prepared requests and publish a dataset."""
from pathlib import Path
import sys

BASE = Path(workflow.basedir).resolve()
SOURCE_PYTHON = BASE.parents[2] / "core/python"
PYTHON = SOURCE_PYTHON if (SOURCE_PYTHON / "rdfproduction").is_dir() else BASE.parents[3] / "python"
if not (PYTHON / "rdfproduction" / "__init__.py").is_file():
    raise ValueError(f"Boundary D requires the Core SnakemakeController installation at {PYTHON}")
PYTHON = str(PYTHON)
sys.path.insert(0, PYTHON)
from rdfproduction import joint_rows, joint_rows_dataset
from rdfproduction import joint_rows_shard_plan as planner
from rdfproduction import joint_rows_whole as capture
from rdfproduction import joint_rows_whole_dataset as datasets
from run_bundle import content_digest, write_json

ROOT = Path(config["products_root"]).resolve()
RUN = Path(config["run"]).resolve()
TASKS = RUN / "tasks"
INDEX = RUN / "index"
SELECTION = RUN / "selection.json"
RECIPE = RUN / "shard-plan.json"
LEDGER = str(Path(config["controller"]).resolve())
INVENTORY = str(Path(config["inventory"]).resolve())
REQUESTS = str(Path(config["requests"]).resolve())
UPSTREAM = joint_rows_dataset.stamp(config["upstream_id"])
PREVIOUS_PLAN = config.get("previous_plan")
PREVIOUS = config.get("previous_dataset")
RECAPTURE = set(map(joint_rows_dataset.stamp, config.get("recapture_shards", [])))
RUN_KEY = content_digest(str(RUN))


def previous_members():
    if not PREVIOUS:
        return {}
    prior, _, index = datasets.open_dataset(PREVIOUS["path"], PREVIOUS["id"], ROOT)
    if index["upstream_id"] != UPSTREAM:
        return {}
    with joint_rows_dataset.pinned_rows(prior / "members.jsonl", index["files"]["members.jsonl"],
                                         scratch=RUN) as rows:
        return {record["shard_id"]: record for record in rows if record["status"] == "accepted"}


rule all:
    input: str(INDEX)


checkpoint plan_whole_shards:
    input:
        ledger=LEDGER,
        inventory=INVENTORY,
        requests=REQUESTS,
        prior=[PREVIOUS_PLAN["path"]] if PREVIOUS_PLAN else []
    output:
        recipe=protected(str(RECIPE)),
        tasks=protected(directory(str(TASKS)))
    params:
        controller=config["controller_plan_id"],
        inventory=config["inventory_id"],
        requests=config["requests_id"],
        policy=config["policy"],
        upstream=UPSTREAM,
        previous=PREVIOUS_PLAN["id"] if PREVIOUS_PLAN else ""
    run:
        prior = planner.open_plan(input.prior[0], params.previous) if input.prior else None
        spec = planner.plan(input.ledger, params.controller, joint_rows.read(input.inventory), params.inventory,
                            params.policy, previous=prior, expected_previous_id=params.previous or None)
        planner.write_plan(output.recipe, spec)
        capture.recipes(output.recipe, spec["plan_id"], input.requests, params.requests, output.tasks,
                        expected_upstream=params.upstream)


def shard_work(wildcards):
    planned = checkpoints.plan_whole_shards.get()
    prior = previous_members()
    for row in joint_rows.read(Path(planned.output.tasks) / "tasks.json")["tasks"]:
        inherited = prior.get(row["shard_id"])
        if inherited and row["shard_id"] not in RECAPTURE and (ROOT / inherited["locator"]).is_dir():
            yield row["shard_id"], inherited["locator"], inherited["product_id"]
        else:
            yield row["shard_id"], f"generation/{RUN_KEY}/{row['shard_id']}/{row['task_id']}", None


rule capture_whole_shard:
    input: str(TASKS / "{shard}.json")
    output: protected(directory(str(ROOT / f"generation/{RUN_KEY}/{{shard}}/{{task}}")))
    wildcard_constraints:
        shard="[0-9a-f]{64}",
        task="[0-9a-f]{64}"
    params:
        interpreter=sys.executable,
        cli='import sys; sys.path.insert(0, sys.argv.pop(1)); from rdfproduction.joint_rows_whole import main; main()',
        python=PYTHON
    shell:
        "{params.interpreter:q} -c {params.cli:q} {params.python:q} capture {input:q} {wildcards.task:q} {output:q}"


rule publish_whole_dataset:
    input:
        products=lambda wc: [str(ROOT / loc) for _, loc, _ in shard_work(wc)],
        previous=[str(Path(PREVIOUS["path"]) / "index.json")] if PREVIOUS else []
    output:
        index=protected(directory(str(INDEX))),
        selection=protected(str(SELECTION))
    params:
        upstream=UPSTREAM,
        previous=PREVIOUS["id"] if PREVIOUS else "",
        recapture=sorted(RECAPTURE)
    run:
        plan = joint_rows.read(RECIPE)
        accepted = []
        for sid, locator, product in shard_work(wildcards):
            if product is None:
                product = joint_rows.read(ROOT / locator / "product.json")["product_id"]
            accepted.append({"shard_id": sid, "locator": locator, "product_id": product})
        chosen = {"schema": "rdf-vjet-joint-generation-selection-v1", "plan_id": plan["plan_id"],
                  "upstream_id": params.upstream, "products": accepted}
        chosen["selection_id"] = content_digest(chosen)
        write_json(output.selection, chosen)
        datasets.publish(RECIPE, plan["plan_id"], output.selection, chosen["selection_id"], ROOT, output.index)
