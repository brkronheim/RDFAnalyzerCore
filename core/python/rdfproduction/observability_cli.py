"""CLI for the read-only production record join."""

import json
from pathlib import Path

from .observability import Production, blocking_stages, descendants, partition_view, source_view, timing


def register(commands):
    for name, help_text in {
        "production-status": "join workflow, scheduler and accepted stage records",
        "explain": "explain a stage or selected logical partition",
        "explain-source": "show catalogue, access and scientific admission evidence",
        "critical-path": "show observed queue, execution and stage handoff durations",
        "partition-stats": "summarize scheduler and input metrics by sample for one batch",
    }.items():
        command = commands.add_parser(name, help=help_text)
        command.add_argument("production", type=Path, help="read-only production locator")
        command.add_argument("--format", choices=("text", "json"), default="text")
        if name != "explain-source":
            scheduler = command.add_mutually_exclusive_group()
            scheduler.add_argument("--live", dest="live", action="store_true",
                                   help="query Condor queue and history read-only")
            scheduler.add_argument("--offline", dest="live", action="store_false",
                                   help="use only the existing records and optional ClassAd capture")
            command.set_defaults(live=None)
            command.add_argument("--classads", type=Path, help="replay an existing Condor JSON array")
        if name == "explain":
            command.add_argument("--stage", required=True)
            partition = command.add_mutually_exclusive_group()
            partition.add_argument("--partition", nargs=2, metavar=("SAMPLE", "SLOT"))
            partition.add_argument("--scheduler-job", metavar="CLUSTER.PROC")
        if name == "partition-stats":
            command.add_argument("--stage", required=True)
            command.add_argument("--sample", help="sample name substring")
            command.add_argument("--target-seconds", type=int, default=3600)
            command.add_argument("--worker-logs", action="store_true", help="also read matching worker stdout")
        if name == "explain-source":
            selection = command.add_mutually_exclusive_group()
            selection.add_argument("--sample")
            selection.add_argument("--file")
    runtime = commands.add_parser("runtime-status", help="check runtime resolved for this stage without building")
    register_runtime_options(runtime)
    launcher = commands.add_parser("stage-run", help="preflight and run a workflow-owned stage")
    register_runtime_options(launcher)
    launcher.add_argument("--record", required=True, type=Path)
    launcher.add_argument("--runnable-at", type=float, help="readiness time from the workflow dispatcher")
    launcher.epilog = "Specify the command and its arguments after --."


def register_runtime_options(runtime):
    runtime.add_argument("stage")
    runtime.add_argument("--root", action="store_true", help="load PyROOT in this interpreter")
    runtime.add_argument("--require-root", help="fail if actual PyROOT version differs")
    runtime.add_argument("--module", action="append", default=[], help="require an importable module")
    runtime.add_argument("--revision", action="append", nargs=2, metavar=("COMPONENT", "REVISION"), default=[])
    runtime.add_argument("--combine", action="store_true", help="require runnable Combine")
    runtime.add_argument("--combine-exe", help="probe the exact Combine executable selected by this stage")


def runtime_options(args):
    return dict(check_root=args.root, require_root=args.require_root, modules=args.module,
                revisions=args.revision, require_combine=args.combine, combine_executable=args.combine_exe)


def _compact(result):
    print(f"{result['production_id']}   scheduler {result['scheduler_observation']}")
    print("Run counts live or captured scheduler attempts. RUNNING_RECORDED uses the last monitor record.")
    print(f"{'Stage':33} {'Original':>8} {'Verified':>8} {'Accepted':>8} {'Run':>4} {'Queue':>5} {'Retry':>5}  Status")
    for name, stage in result["stages"].items():
        states = stage.get("partition_states", {})
        expected = stage.get("expected_original_partitions")
        active = states.get("RUNNING", 0) if result["scheduler_observation"] in {"LIVE", "CAPTURE"} else "-"
        retry = states.get("RETRY_ATTEMPTS_ACTIVE", 0)
        queued = states.get("QUEUED", 0) if result["scheduler_observation"] in {"LIVE", "CAPTURE"} else "-"
        print(f"{name:33} {expected if expected is not None else '-':>8} "
              f"{stage.get('monitor_verified_leaves', '-'):>8} {stage.get('accepted_leaves', '-'):>8} {active:>4} "
              f"{queued:>5} {retry:5}  {stage['status']}")
    for command in sorted({stage["monitoring_command"] for stage in result["stages"].values()
                           if stage.get("monitoring_command")}):
        print(f"CERN EosSubmit monitor: {command}")
    for issue in result["issues"]:
        print(f"Evidence unavailable for {issue['record']} ({issue['reason']})")



def _explain(result):
    if "requested_slot" in result:
        print(f"{result['stage']}  {result['sample']}/{result['original_slot']}  {result['recovery']}")
        print(f"Coverage {result['coverage']}")
        if result.get("monitoring_command"):
            print(f"  CERN EosSubmit monitor: {result['monitoring_command']}")
        for leaf in result["accepted_leaves"]:
            print(f"  slot {leaf['slot']}  {len(leaf['partition']['files'])} files  "
                  f"Condor {'.'.join(map(str, leaf['attempt']))}")
        for row in result["attempts"]:
            print(f"  Condor {row['cluster']}.{row['proc']}  slot {row['logical_slot']}  "
                  f"{row['scheduler_state']}  exit {row['exit_code']}  "
                  f"{row['fault'] or ''} {row['hold_reason'] or ''}")
            for excerpt in row["diagnostic_excerpt"]:
                print(f"    {excerpt}")
        return
    stage = result["stage"]
    print(f"{stage['stage_id']}  {stage['status']}  {stage['reason']}")
    if stage.get("monitoring_command"):
        print(f"  CERN EosSubmit monitor: {stage['monitoring_command']}")
    if stage["record"]:
        print(f"  Record {stage['record']}")
    for name, blocker in result["upstream_blockers"].items():
        if not blocker["missing_dependencies"]:
            print(f"  Waiting on {name}  {blocker['status']}  {blocker['reason']}")
    if result["blocked_downstream"]:
        print("  Downstream blocked " + ", ".join(result["blocked_downstream"]))
    if result["current_release"]:
        print("  Current release reference " + result["current_release"]["path"])


def _source(result):
    counts = ", ".join(f"{value:,} {key}" for key, value in result["totals"].items())
    print(f"{result['production_id']}  {counts}")
    print(f"Catalogue-valid rechecks {result['catalogue_valid_entries']}, "
          f"advertised replicas {result['with_advertised_replicas']}, "
          f"readable rechecks {result['readable_probed_files']}")
    print(f"Samples {result['complete_samples']} complete, {result['invalid_samples']} invalid")
    if result["file"] and not result["matches"]:
        print(f"  No admission record for {result['file']}")
    for row in result["matches"]:
        print(f"  {row['sample']}  {row['manifest_membership']}  {result['file']}")
        catalogue = result["catalogue_entry"]
        validity = catalogue.get("is_file_valid") if catalogue else "unobserved"
        evidence = row["accessibility_and_replica_evidence"]
        replicas = sorted(evidence.get("rucio", {}).get("rses", {})) if evidence else None
        attempts = evidence.get("attempts", []) if evidence else []
        replica_label = "unobserved"
        if replicas is not None:
            replica_label = ", ".join(replicas) if replicas else "none advertised"
        readability = f"{sum(bool(attempt.get('ok')) for attempt in attempts)}/{len(attempts)}" if attempts else "unobserved"
        print(f"    Catalogue validity {validity}  Replicas {replica_label}  Readable probes {readability}")



def _timing(result):
    def elapsed(value):
        return f"{value:.1f}" if value is not None else "-"

    print("Seconds  |  handoff includes all time between upstream acceptance and submit")
    print(f"{'Stage':33} {'Handoff':>8} {'Queue p50':>10} {'Worker p50':>10} {'Exit→accept':>12} {'Rule':>7}")
    for name, row in result["stages"].items():
        handoff = (row["ready_to_submit"] or {}).get("seconds")
        acceptance = (row["last_observed_exit_to_accept"] or {}).get("seconds")
        rule = (row["measured_stage_execution"] or {}).get("seconds")
        values = (handoff, row["queue_median_seconds"], row["worker_median_seconds"], acceptance, rule)
        if any(value is not None for value in values):
            print(f"{name:33} {elapsed(handoff):>8} {elapsed(values[1]):>10} {elapsed(values[2]):>10} "
                  f"{elapsed(acceptance):>12} {elapsed(rule):>7}")

def dispatch(args):
    if args.command == "runtime-status":
        from .runtime_observation import runtime_report
        result = runtime_report(args.stage, **runtime_options(args))
        print(json.dumps(result, indent=2))
        return 1 if result["errors"] else 0
    production = Production(args.production)
    if args.command == "explain-source":
        result = source_view(production, sample=args.sample, file=args.file)
    else:
        options = {"live": args.live if args.live is not None else args.classads is None,
                   "supplied": args.classads}
        if args.command == "partition-stats":
            from .partition_statistics import partition_stats, print_partition_stats
            result = partition_stats(production, args.stage, args.sample, args.target_seconds,
                                     args.worker_logs, **options)
            if args.format == "text":
                print_partition_stats(result)
                return 0
        elif args.command == "explain" and (args.partition or args.scheduler_job):
            partition = args.partition or production.lookup_partition(args.stage, args.scheduler_job)
            result = partition_view(production, args.stage, *partition, **options)
        else:
            stages = production.view(**options)
            if args.command == "explain":
                stage = stages[args.stage]
                result = production.envelope(stage=stage, blocked_downstream=descendants(stages, args.stage),
                                             upstream_blockers=blocking_stages(stages, args.stage),
                                             current_release=production.release() if stage["kind"] == "publication"
                                             else None)
            elif args.command == "critical-path":
                result = production.envelope(stages=timing(stages, production.observed),
                                             concurrency=production.concurrency_view(stages))
            else:
                result = production.envelope(stages=stages, current_release=production.release(),
                                             concurrency=production.concurrency_view(stages))
                if args.format == "text":
                    _compact(result)
                    return 0
    if args.format == "json":
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        {"explain": _explain, "explain-source": _source, "critical-path": _timing}[args.command](result)
        for issue in result["issues"]:
            print(f"Evidence unavailable for {issue['record']} ({issue['reason']})")
    return 0
