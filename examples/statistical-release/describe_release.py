"""Describe a verified statistical stage for the standard campaign_closure sealer."""
import argparse
import hashlib
import json
from pathlib import Path

from site_test import CHECK


def read(path):
    return json.loads(path.read_text())


def describe(stage):
    env = stage / "environment"
    contract = read(stage / "model/contract.json")
    verified = read(stage / "reference/statistical-verification.json")
    runtime = read(env / "runtime.json")
    external = read(env / "external.json")
    sources = read(stage / "source.json")
    profile = hashlib.sha256()
    for name in ("runtime.json", "external.json", "controller-site.json"):
        profile.update((env / name).read_bytes())
    external_digest = hashlib.sha256(json.dumps(external, sort_keys=True, separators=(",", ":"),
                                               allow_nan=False).encode()).hexdigest()
    deps = [dict(name=name, location=path, evidence="environment/external.json",
                 **{"class": "immutable-external"})
            for name, path in {"el9": runtime["image"], **runtime["prefixes"]}.items()]
    deps.append({"name": "x86_64 Linux, Python >=3.9 and qualified unprivileged namespaces via bwrap, apptainer or singularity",
                 "class": "host-requirement", "evidence": "site/RUNTIME.md"})
    return dict(name="V+jets W50 2022 preEE dilepton statistical input", boundary=contract["boundary"],
                release_kind="rdf-statistical-model-release-v1",
                restore_driver="site/restore_driver.py", sources=sources,
                statistical_contract="model/contract.json", sample_registry="model/source.json",
                statistics={key: verified[key] for key in CHECK},
                site_runtime=dict(profile_sha256=profile.hexdigest(), external_identity=external_digest),
                external_requirements=deps,
                evidence=dict(sources=["source.json", "native/write_shapes.cc", "model/build_model.py"],
                              environment=["environment/external.json", "environment/runtime.json",
                                           "environment/controller-site.json", "site/RUNTIME.md"],
                              dataset=["model/source.json", "model/evidence/dataset.yaml.gz"],
                              physics_resources=["model/source.json", "model/evidence/response.json.gz",
                                                 "model/evidence/original-crop.npz"],
                              workflow=["site/restore_driver.py", "model/contract.json"],
                              coverage=["model/partitions.json.gz", "model/evidence/prep_submission.json.gz",
                                        "model/evidence/all_outputs_verified.txt.gz", "model/evidence/output_validation.json.gz"],
                              normalization=["model/source.json","model/evidence/response_inventory.json.gz"],
                              fit_inputs=["reference/card.txt", "reference/shapes.root",
                                          "reference/statistical-verification.json", "model/reference_shapes.tsv"]))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("stage", type=Path)
    print(json.dumps(describe(p.parse_args().stage), indent=2, sort_keys=True, allow_nan=False))
