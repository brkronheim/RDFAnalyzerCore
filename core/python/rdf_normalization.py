"""Post-job normalization from the counters that the worker actually persisted."""
import json
import math
from pathlib import Path

from analysis_inputs import dataset_luminosity, normalization_record
from dataset_manifest import normalize_generator_weight_mode
from metadata_io import load_metadata_records
from run_bundle import content_digest, file_digest, load_artifact_receipt, write_json


def _leaves(path, sample):
    leaves = load_metadata_records(str(path))
    if not leaves or any(r["sample"] not in (sample, "unknown") for r in leaves):
        raise ValueError(f"Metadata leaves do not belong to dataset {sample}: {path}")
    return leaves


def _inclusive(path, sample, leaves):
    import uproot

    names = {"sum_weights": "weightSum", "sum_sign_weights": "weightSignSum"}
    counters = {}
    with uproot.open(path) as f:
        for field, suffix in names.items():
            key = f"counter_{suffix}_{sample}"
            if key not in f:
                continue
            h = f[key]
            if not h.classname.startswith("TH1") or len(h.values(flow=False)) != 1:
                raise ValueError(f"Expected scalar normalization counter {key} in {path}")
            # Match TH1::Integral(0, nbins+1), including under- and overflow.
            value = sum(map(float, h.values(flow=True)))
            if not math.isfinite(value):
                raise ValueError(f"Nonfinite inclusive counter {key}")
            leaf_key = ("service.counter.inclusive_gen_sum" if field == "sum_weights"
                        else "service.counter.inclusive_sign_sum")
            attested = sum(leaf_key in r["provenance"] for r in leaves)
            counters[field] = dict(root_key=key, value=value, reporting_leaves=attested,
                                   total_leaves=len(leaves))
    entries = [r["provenance"].get("service.counter.inclusive_events") for r in leaves]
    counters["event_count"] = sum(map(int, entries)) if all(v is not None for v in entries) else None
    return counters


def snapshot_coverage(path, sample, root_sha256):
    """A verified merge attests its *prepared partitions*; plain workers have unknown dataset scope."""
    snapshot = Path(path).with_suffix(".snapshot.json")
    unknown = {"status": "unknown", "scope": "prepared partitions", "source": None}
    if not snapshot.exists():
        return unknown
    raw = json.loads(snapshot.read_text())
    if raw.get("kind") != "verified-merge":
        return unknown
    snap = load_artifact_receipt(snapshot)
    config = snap["configuration"]
    if (config.get("dataset") != sample
            or snap["files"].get(str(Path(path).resolve())) != root_sha256):
        raise ValueError(f"Coverage snapshot does not bind this dataset and ROOT content: {snapshot}")
    if "input_coverage" not in config:
        return unknown
    evidence = config["input_coverage"]
    missing = evidence["missing_partitions"]
    if evidence["status"] != ("partial" if missing else "complete"):
        raise ValueError(f"Inconsistent verified coverage: {snapshot}")
    losses = [{"slot": row["slot"], "files": row["partition"]["files"],
               "range": row["partition"]["range"],
               "kind": "whole_files" if row["partition"]["range"] is None else "entry_range"}
              for row in missing]
    return {**evidence, "losses": losses, "scope": "prepared partitions", "source": snap["artifact_id"],
            "verified_output_index": snap["parents"]["verified_output_index"]}


def counter_normalization(dataset, manifest, path, root_sha256, bundle_id, *, allow_partial=False):
    """Compute the scale and receipt together from one input bank and its inclusive ROOT counters."""
    sample = dataset["name"]
    leaves = _leaves(path, sample)
    mode = normalize_generator_weight_mode(dataset.get("generator_weight_mode", "full"))
    field, leaf_field = (("sum_sign_weights", "inclusive_sign_sum") if mode == "sign"
                         else ("sum_weights", "inclusive_gen_sum"))
    branches = set()
    confirmed_generator_branches = 0
    stages = set()
    observed_modes = set()
    counters = _inclusive(path, sample, leaves)
    attestations = []
    for leaf in leaves:
        prov = leaf["provenance"]
        worker_mode = prov.get("plugin.genWeightManager.weight_mode")
        observed_modes.add(worker_mode or "legacy_unspecified")
        if worker_mode is not None and normalize_generator_weight_mode(worker_mode) != mode:
            raise ValueError(f"{sample}: worker generator convention {worker_mode} differs from {mode}")
        stage = prov.get("task.normalization.stage")
        if stage is not None and stage != "deferred_post_job":
            raise ValueError(f"{sample}: refusing post-job normalization of {stage} worker")
        stages.add(stage or "legacy_unspecified")
        counter_branch = prov.get("service.counter.weight_branch", "unknown")
        generator_branch = prov.get("plugin.genWeightManager.base_weight_column")
        if generator_branch is not None:
            if generator_branch != counter_branch:
                raise ValueError(f"{sample}: inclusive counter branch {counter_branch!r} "
                                 f"differs from generator weight branch {generator_branch!r}")
            confirmed_generator_branches += 1
        branches.add(counter_branch)
        attestations.append(prov.get("service.counter." + leaf_field))
    if len(branches) > 1 or "" in branches:
        raise ValueError(f"{sample}: inconsistent or disabled inclusive counter branch")
    if field not in counters:
        raise ValueError(f"{sample}: missing required inclusive {field} ROOT counter")
    denominator = counters[field]["value"]
    if all(v is not None for v in attestations):
        values = list(map(float, attestations))
        # Merged TH1 sums may associate floating point additions differently.
        tolerance = 4 * math.ulp(1.) * len(values) * sum(map(abs, values))
        if any(not math.isfinite(v) for v in values) or abs(math.fsum(values) - denominator) > tolerance:
            raise ValueError(f"{sample}: merged {field} disagrees with worker leaves")
        attestation = "all_leaves"
    elif len(leaves) > 1 and (any(v is not None for v in attestations) or mode == "sign"):
        raise ValueError(f"{sample}: missing per-leaf evidence for the merged {field}")
    else:
        attestation = "persisted_aggregate_only"

    cov = snapshot_coverage(path, sample, root_sha256)
    if cov["status"] == "partial" and not allow_partial:
        raise ValueError(f"{sample}: normalization on incomplete verified input requires explicit partial policy")
    rec = normalization_record(dataset, denominator, dataset_luminosity(manifest, dataset), inputs=[path])
    supplied = {k: "manifest" if dataset.get(k) is not None else "default"
                for k in rec["factors"]}
    by_year = manifest.get("lumi_by_year", {})
    year = dataset.get("year")
    lumi_origin = ("lumi_by_year" if isinstance(by_year, dict) and
                   by_year.get(year, by_year.get(str(year))) is not None else "lumi")
    return dict(**rec, sample=sample, era=dataset.get("era"), year=dataset.get("year"),
                bundle_id=bundle_id, source_sha256=root_sha256, inclusive=counters,
                denominator_source=dict(kind="inclusive_worker_ROOT_counter",
                                        root_key=counters[field]["root_key"], branch=branches.pop(),
                                        scope="before_analysis_filters", validation=attestation,
                                        generator_branch_confirmed_leaves=confirmed_generator_branches,
                                        total_leaves=len(leaves)),
                factor_sources=supplied, luminosity_source=lumi_origin,
                observed_generator_modes=sorted(observed_modes), units=dict(xsec="pb", lumi_fb="fb^-1"),
                worker_stages=sorted(stages), coverage=cov,
                policy="use_surviving_inclusive_sum" if cov["status"] == "partial" else "use_observed_inclusive_sum",
                stitching=dict(denominator_adjustment="none_in_this_calculation",
                               upstream_event_weight="inspect_worker_weight_ancestry"))


def publish_receipt(path, normalization, products):
    """Publish after bank publication. Each product binds actual source keys, fields and final bytes."""
    body = dict(schema="rdf-normalization-v1", normalization=normalization, products=products)
    record_id = content_digest(body)
    write_json(path, {**body, "id": record_id})
    return record_id


def inspect_normalization(plan, metadata, receipt=None, output=None):
    if not metadata or not plan.get("matched_leaf"):
        raise ValueError("Use --metadata ROOT to bind normalization to a worker observation")
    if not output:
        raise ValueError("Use --output ROOT_KEY to identify the consumed product")
    import uproot
    with uproot.open(metadata) as f:
        if output not in f:
            raise ValueError(f"No persisted ROOT key {output!r} in normalization input")
    sample = plan["context"].get("sample") or plan["matched_leaf"]["sample"]
    leaves = _leaves(metadata, sample)
    matched = [r for r in leaves if r["id"] == plan["matched_leaf"]["job"]]
    if len(matched) != 1 or any(matched[0]["provenance"].get(k) != v
                                 for k, v in plan.get("provenance", {}).items()):
        raise ValueError("Worker plan leaf is absent from normalization input")
    if receipt is None:
        provenance = matched[0]["provenance"]
        stage = {k.removeprefix("task.normalization."): v for k, v in provenance.items()
                 if k.startswith("task.normalization.")}
        return dict(sample=sample, source_key=output, state="worker_metadata_only",
                    worker=stage or {"stage": "unavailable"}, inclusive=_inclusive(metadata, sample, leaves),
                    coverage={"status": "unknown"}, scope="Inclusive counters describe this ROOT file; worker stage describes the matched leaf")
    receipt = Path(receipt)
    body = json.loads(receipt.read_text())
    record_id = body.pop("id", None)
    if body.get("schema") != "rdf-normalization-v1" or record_id != content_digest(body):
        raise ValueError("Malformed or changed normalization receipt")
    norm = body["normalization"]
    if norm["source_sha256"] != file_digest(Path(metadata)) or norm["sample"] != sample:
        raise ValueError("Normalization receipt belongs to different ROOT content or sample")
    products = [p for p in body["products"] if output in p["source_keys"]]
    if len(products) != 1:
        raise ValueError(f"No unique normalized product mapping for {output}")
    product = products[0]
    name = product["file"]
    if Path(name).name != name or file_digest(receipt.parent / name) != product["sha256"]:
        raise ValueError("Normalized product missing or changed")
    return dict(state="verified_normalized_product", id=record_id, source_key=output,
                product=product, fields=product["source_keys"][output], **norm)


def format_normalization(result):
    if result["state"] == "worker_metadata_only":
        return (f"{result['sample']} / {result['source_key']} — {result['scope']}\n"
                f"Worker {json.dumps(result['worker'], sort_keys=True)}\n"
                f"Inclusive {json.dumps(result['inclusive'], sort_keys=True)}\nDataset coverage unknown")
    src = result["denominator_source"]
    return (f"{result['sample']} / {result['source_key']} → {result['product']['file']} "
            f"({', '.join(f'{k} × scale^{v}' for k,v in result['fields'].items())})\n"
            f"Dataset scale {result['scale']:.12g} from {src['root_key']} = {result['denominator']:.12g} "
            f"({result['generator_weight_mode']}, {src['scope']}, branch {src['branch']})\n"
            f"Cross section {result['factors']['xsec']} pb, luminosity {result['lumi_fb']} fb^-1, "
            f"filter efficiency {result['factors']['filter_efficiency']}, k-factor {result['factors']['kfac']}, "
            f"extra scale {result['factors']['extra_scale']}\n"
            f"Inclusive {json.dumps(result['inclusive'], sort_keys=True)}\n"
            f"Bank moments ({result['product'].get('scope', 'unavailable')}): {result['product'].get('filled_moments')}\n"
            f"Coverage {result['coverage']['status']} ({result['coverage']['scope']}), policy {result['policy']}")
