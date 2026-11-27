"""Resolve the DY release summary from its worker and reduction receipts before sealing."""
import argparse
import json
from pathlib import Path


def describe(root):
    def read(name):
        return json.loads((root/name).read_text())
    data = read("config/dataset.json")
    release = read("source/sources.json")["repositories"]
    prefix = "reference/fit/" + data["sample"]
    norm_path = prefix+".normalization.json"
    norm = read(norm_path)["normalization"]
    pidx = read("reference/verified.json")
    if (pidx["coverage"] != "complete" or pidx["missing"] or pidx["quarantined"] or
        norm["coverage"]["verified_output_index"] != pidx["index_id"]):
        raise ValueError("DY reference reduction requires all prepared and verified partitions")
    if norm["generator_weight_mode"] != "full" or norm["denominator"] != norm["inclusive"]["sum_weights"]["value"]:
        raise ValueError("DY reference denominator must be the inclusive full generator-weight sum")
    runtime = read("environment/runtime.json")
    files = [p.relative_to(root).as_posix() for p in sorted((root/"reference/fit").glob("*.npz"))]
    if len(files) != 3:
        raise ValueError("Expected three qualified DY fit-input banks")
    external = [dict(name=name, **{"class": "immutable-external"}, locator=loc, evidence="environment/external.json")
                for name,loc in {"cms-el9-image":runtime["image"], **runtime["prefixes"]}.items()]
    external.append(dict(name="x86-64 Linux kernel, unprivileged user namespaces, bwrap and Python 3.9+",
                         **{"class":"host-requirement"},evidence="environment/isolate.py"))
    return dict(name="CMS DY+2-jets 2022 preEE bounded fit inputs",
        boundary="All entries of one identified input file. Endpoint is this MC sample's normalized banks used by prepare_joint_histogram_fit.py. Separate FastForest qualification begins at prepared feature rows.",
        evidence=dict(sources=["source/sources.json","tooling-source/sources.json","model/source/model_worker.cc"],
            environment=["environment/runtime.json","environment/external.json","environment/controller-site.json"],
            dataset=["config/dataset.json"], physics_resources=["config/payloads.json","model/bundle/bundle_manifest.json"],
            workflow=["workflow/Snakefile","config/worker.json","workflow/restore_driver.py"],
            coverage=["reference/verified.json"], normalization=[norm_path],fit_inputs=files),
        restore_driver="workflow/restore_driver.py", external_requirements=external,
        recovery="Every logical file in files is embedded as objects/<first two SHA-256 hex chars>/<SHA-256>. Versioned software and the OS image are external.",
        native_revisions={r["destination"]:r["commit"] for r in release if "/extern/" not in r["destination"]},
        tooling_revisions={r["destination"]:r["commit"] for r in read("tooling-source/sources.json")["repositories"]},
        dataset=dict(sample=data["sample"],era=data["era"],files=data["files"],partitions=data["partitions"]),
        cms_payloads=[dict(path=p["path"],sha256=p["sha256"]) for p in read("config/payloads.json")],
        models=read("model/bundle/bundle_manifest.json")["files"],
        normalization={k:norm[k] for k in ("denominator_name","denominator","denominator_source","generator_weight_mode",
                                             "factors","lumi_fb","scale","inclusive")},
        coverage={k:pidx[k] for k in ("coverage","catalogue_coverage","missing","quarantined","partial_approvals")},
        endpoints=files)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("staged_tree",type=Path)
    parser.add_argument("output",type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(describe(args.staged_tree), indent=2, sort_keys=True)+"\n")
