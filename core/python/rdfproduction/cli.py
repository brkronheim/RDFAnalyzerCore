"""Inspect and run a sealed RDFAnalyzerCore production stage from a JSON spec."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .controller import _output_signatures, preflight, run_directory, run_stage, status
from .specs import inspect_spec


def main(argv=None):
    parser = argparse.ArgumentParser(prog="rdfproduction", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    interval = commands.add_parser("interval-plan", help="seal a bounded interval ledger without dispatching")
    interval.add_argument("source",type=Path,help="JSONL of sample, file_sha256, tree, start, stop and optional resource_class")
    interval.add_argument("destination",type=Path,help="new controller-local SQLite database")
    interval.add_argument("--campaign-id",required=True,help="pinned scientific execution namespace")
    interval.add_argument("--input-sha256",required=True)
    interval.add_argument("--window",type=int,default=128)
    interval.add_argument("--batch",type=int,default=32)
    interval.add_argument("--max-attempts",type=int,default=3)
    ledger = commands.add_parser("interval-status", help="inspect persisted partition and attempt counts")
    ledger.add_argument("database",type=Path)
    inspect = commands.add_parser("inspect", help="resolve a spec and verify its local inputs")
    inspect.add_argument("spec", type=Path)
    inspect.add_argument("--format", choices=("text", "json"), default="text")
    runtime = commands.add_parser("preflight", help="build and validate the runtime without discovery or submission")
    runtime.add_argument("spec", type=Path, nargs="+")
    prepare = commands.add_parser("prepare", help="discover inputs and stage a new batch")
    prepare.add_argument("spec", type=Path)
    smoke = commands.add_parser("smoke", help="run the staged analysis against representative inputs locally")
    smoke.add_argument("spec", type=Path)
    submit = commands.add_parser("submit", help="prepare and submit a batch without waiting for output")
    submit.add_argument("spec", type=Path)
    execute = commands.add_parser("execute", help="run or resume production and publish a verified output index")
    execute.add_argument("spec", type=Path)
    execute.add_argument("--output-index", type=Path, required=True)
    execute.add_argument("--local-workers", type=int, help="worker limit for local execution or a local Dask cluster")
    execute.add_argument("--retry-limit", type=int, help="raise the retry budget without changing the sealed spec")
    execute.add_argument("--allow-partial", action="store_true",
                         help="accept exhausted Condor partitions if every dataset has verified output")
    prune = commands.add_parser("prune-inputs", help="write a reviewed manifest excluding whole input omissions")
    prune.add_argument("--output-index", type=Path, required=True)
    prune.add_argument("--manifest", type=Path, required=True)
    prune.add_argument("--dataset", required=True)
    prune.add_argument("--destination", type=Path, required=True)
    verify = commands.add_parser("verify", help="check artifact receipts, optionally querying storage")
    verify.add_argument("--output-index", type=Path, required=True)
    verify.add_argument("--merge-receipt", type=Path)
    verify.add_argument("--storage", action="store_true")
    recorded = commands.add_parser("status", help="show recorded state for an RDF production run")
    recorded.add_argument("run_dir", type=Path)
    merge = commands.add_parser("merge", help="merge a complete verified output index")
    merge.add_argument("--output-index", type=Path, required=True)
    merge.add_argument("--destination", type=Path, required=True)
    merge.add_argument("--receipt", type=Path, required=True)
    merge.add_argument("--performance-receipt", type=Path, help="record explicit operational merge timing separately")
    merge_mode = merge.add_mutually_exclusive_group()
    merge_mode.add_argument("--sparse-only", action="store_true")
    merge_mode.add_argument("--nominal-only", action="store_true")
    merge.add_argument("--metadata-merger", type=Path)
    merge.add_argument("--data-merge-threads", type=int, default=1)
    merge.add_argument("--hadd-jobs", type=int, default=4)
    merge.add_argument("--xrdcp-jobs", type=int, default=4)
    merge.add_argument("--semantic-config-compatibility", type=Path)
    workload = commands.add_parser("workload-plan", help="preview whole-file packing from frozen metadata without submission")
    workload.add_argument("--manifest", required=True)
    workload.add_argument("--file-lists", required=True)
    workload.add_argument("--profile", required=True)
    workload.add_argument("--entry-cache", required=True)
    workload.add_argument("--files-per-job", type=int, default=50)
    workload.add_argument("--tree", default="Events")
    from . import observability_cli
    observability_cli.register(commands)
    argv = list(sys.argv[1:] if argv is None else argv)
    child_command = []
    if argv and argv[0] == "stage-run" and "--" in argv:
        split = argv.index("--")
        argv, child_command = argv[:split], argv[split + 1:]
    args = parser.parse_args(argv)
    try:
        if args.command == "stage-run":
            from .stage_lifecycle import run_checked_stage
            return run_checked_stage(args.stage, args.record, child_command,
                                     runtime_options=observability_cli.runtime_options(args),
                                     runnable_at=args.runnable_at)
        if args.command in {"production-status", "explain", "explain-source", "critical-path", "runtime-status",
                            "partition-stats"}:
            return observability_cli.dispatch(args)
        if args.command == "workload-plan":
            from .jobs.job_config import preview_workload_plan
            print(json.dumps(preview_workload_plan(
                dataset_manifest_path=args.manifest, file_list_dir=args.file_lists,
                partition_profile=args.profile, input_metadata_cache=args.entry_cache,
                files_per_job=args.files_per_job, tree_name=args.tree
            ), indent=2, sort_keys=True))
        elif args.command == "interval-plan":
            from .interval_plan import prepare_interval_store
            print(json.dumps(prepare_interval_store(args.source,args.destination,args.campaign_id,args.input_sha256,
                window=args.window,batch=args.batch,max_attempts=args.max_attempts),indent=2))
        elif args.command == "interval-status":
            from contextlib import closing
            from .partition_store import PartitionStore
            with closing(PartitionStore(args.database)) as store:
                print(json.dumps(store.summary(),indent=2))
        elif args.command == "inspect":
            plan = inspect_spec(args.spec)
            if args.format == "json":
                print(json.dumps(plan, indent=2, sort_keys=True))
            else:
                name = plan["task_parameters"]["name"]
                print(f"{name}  {plan['spec_id']}\n"
                      f"Bundle {plan['bundle_id']}\n"
                      f"Run directory {run_directory(name, workspace=plan.get('state_root'))}\n"
                      f"Backend {plan.get('backend', 'htcondor')}\n"
                      "Prepare → execute or resume → verify → publish output index")
        elif args.command == "status":
            print(json.dumps(status(args.run_dir), indent=2, sort_keys=True))
        elif args.command == "preflight":
            results = preflight(*args.spec)
            print(json.dumps(results[0] if len(results) == 1 else results, sort_keys=True))
        elif args.command == "prune-inputs":
            from .output_index import prune_manifest_inputs
            print(json.dumps(prune_manifest_inputs(
                args.output_index, args.manifest, args.destination, args.dataset
            ), indent=2, sort_keys=True))
        elif args.command == "verify":
            from .artifacts import verify_outputs
            print(json.dumps(verify_outputs(
                args.output_index, args.merge_receipt,
                check_signatures=_output_signatures if args.storage else None,
            ), indent=2, sort_keys=True))
        elif args.command == "merge":
            from partial_merge import merge_verified_outputs
            from .performance import PerformanceRecorder
            from run_bundle import find_bundle, write_json
            performance_path = args.performance_receipt
            if performance_path and (performance_path.exists() or find_bundle(performance_path)
                                     or performance_path.resolve() in {
                                         args.receipt.resolve(), args.output_index.resolve()
                                     }):
                raise ValueError("Choose a new performance receipt outside the inputs and merge receipt")
            with PerformanceRecorder("merge") as measured:
                merge_verified_outputs(
                    args.output_index, args.destination, check_signatures=_output_signatures, receipt=args.receipt,
                    sparse_only=args.sparse_only, nominal_only=args.nominal_only, metadata_merger=args.metadata_merger,
                    data_merge_threads=args.data_merge_threads, hadd_jobs=args.hadd_jobs, xrdcp_jobs=args.xrdcp_jobs,
                    semantic_config_compatibility=args.semantic_config_compatibility,
                )
            if performance_path:
                receipt = json.loads(args.receipt.read_bytes())
                write_json(performance_path, dict(measured.to_dict(), product_id=receipt["receipt_id"]))
            print(args.receipt)
        else:
            print(run_stage(args.spec, output_index=getattr(args, "output_index", None),
                            submit_only=args.command == "submit", smoke_only=args.command == "smoke",
                            local_workers=getattr(args, "local_workers", None),
                            retry_limit=getattr(args, "retry_limit", None),
                            allow_partial=getattr(args, "allow_partial", False)))
    except (ValueError, RuntimeError, OSError, ImportError, KeyError, TypeError) as exc:
        parser.exit(1, f"rdf-production: {exc}\n")
    return 0
