"""Exercise real archived dependencies on a disposable, unlinked copy of a release."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def check(campaign, output):
    manifest = json.loads((campaign/"manifest.json").read_text())
    members = manifest["files"]
    payload = next(k for k in members if k.endswith("jet_jerc.json.gz"))
    norm = manifest["release"]["evidence"]["normalization"][0]
    source = next(k for k in members if k.endswith(".pack"))
    cases = (("missing JEC", payload, None), ("wrong JEC bytes",payload,b"other calibration"),
             ("missing fold model","model/bundle/model_even.txt",None),
             ("modified fold model","model/bundle/model_odd.txt",b"other trained weights"),
             ("wrong source pack",source,b"different commit pack"),
             ("missing NanoAOD","data/DY.root",None),
             ("wrong NanoAOD","data/DY.root",b"wrong replica"),
             ("altered denominator receipt",norm,b'{"denominator_name":"sum_sign_weights"}'))
    results = []
    with tempfile.TemporaryDirectory(dir=output.parent) as scratch:
        clone = Path(scratch)/"campaign"
        shutil.copytree(campaign, clone)
        for name,logical,wrong in cases:
            digest = members[logical]["sha256"]
            target = clone/"objects"/digest[:2]/digest
            saved = target.rename(Path(scratch)/"saved")
            if wrong is not None:
                target.write_bytes(wrong)
            proc = subprocess.run([sys.executable,"-I",str(clone/"campaign.pyz"),"verify",str(clone),
                                   "--expect",manifest["campaign_id"]],capture_output=True,text=True)
            if proc.returncode == 0 or digest not in proc.stderr:
                raise ValueError(f"{name}: expected an artifact-specific verification failure: {proc.stderr}")
            results.append(dict(control=name, role=logical, diagnostic=proc.stderr.strip(), exit=proc.returncode))
            saved.replace(target)
    output.write_text(json.dumps(results,indent=2)+"\n")


if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("campaign",type=Path)
    p.add_argument("result",type=Path)
    a=p.parse_args()
    check(a.campaign,a.result)
