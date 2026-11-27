"""Qualify event migration and candidate identity on the campaign's first 2,400 entries."""
import json
import os
from pathlib import Path
import subprocess
import sys

import awkward as ak
import numpy as np
import uproot
import yaml

STAGE = Path("/campaign")
sys.path.insert(0, str(STAGE/"controller"))
from compare_worker_products import skim_signature
from run_bundle import write_json


def main():
    work = Path("/work")
    config = yaml.safe_load((work/"workers/0/worker.yaml").read_text())
    directory = work/"migration"
    directory.mkdir()
    reference = STAGE/"reference/migration"
    # Each reference tree was created by the qualified v3 worker. The ordinary
    # winner and dense packet probes deliberately have different booking graphs.
    for mode in ("winners", "dense"):
        out = directory/mode
        out.mkdir()
        cfg = dict(config, firstEntry="0", lastEntry="2400", metaFile=str(out/"meta.root"),
                   saveFile=str(out/"skim.root"), observationalPlanFile=str(out/"plan.json"),saveDirectory=str(out))
        if mode == "winners":
            cfg.update(enableSkim="true", saveConfig=str(reference/"winner-columns.yaml"))
            products = ["skim.root"]
        else:
            cfg.update(vjetJointRowRegion="false", vjetJointProbeFile=str(out/"joint"))
            products = ["joint-rows.root", "joint-weights.root"]
        path = out/"worker.yaml"
        path.write_text(yaml.safe_dump(cfg))
        with (out/"worker.log").open("w") as log:
            subprocess.run([os.environ.get("RDF_RELEASE_WORKER", STAGE/"runtime/bin/vjets"), path],cwd=STAGE/"resources/bundle",
                           stdout=log,stderr=subprocess.STDOUT,check=True)
        for key in products:
            if skim_signature(out/key) != skim_signature(reference/key):
                raise ValueError(f"Changed event IDs, original jet indices, signed weights or lane packet in {key}")
    plan = json.loads((directory/"dense/plan.json").read_text())
    labels = [r["label"] for r in plan["records"] if r["kind"] == "lane"]
    with uproot.open(directory/"dense/joint-rows.root") as f:
        t = f["joint_probe"]
        rows = ak.to_numpy(t["joint_hist_rows"].array())[:, ::2]
        nominal = rows[:, labels.index("Nominal")]
        migrations = {}
        for label in ("AbsoluteUp", "jerUp"):
            varied = rows[:, labels.index(label)]
            migrations[label] = {"in": int(np.count_nonzero((nominal < 0) & (varied >= 0))),
                                 "out": int(np.count_nonzero((nominal >= 0) & (varied < 0)))}

    with uproot.open(directory/"winners/skim.root") as f:
        gen = f["Events"]["genWeight"].array(library="np")
    write_json(directory/"qualification.json",dict(physics="exact tree schema, entries and every branch buffer",
        candidate_rows=len(gen),positive=int((gen>0).sum()),negative=int((gen<0).sum()),migrations=migrations,
        labels=len(labels),range=[0,2400]))


if __name__ == "__main__":
    main()
