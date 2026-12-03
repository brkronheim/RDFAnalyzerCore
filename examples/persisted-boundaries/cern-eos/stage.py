import argparse
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path

parser = argparse.ArgumentParser(description="Stage the three pinned Boundary D objects once in CERN personal EOS.")
parser.add_argument("evidence_directory", type=Path)
root = parser.parse_args().evidence_directory.resolve(strict=True)
pin = json.loads((root.parent / "xrootd/prepared/plan.json").read_text())
eos = "eoshome-b.cern.ch:1094"
prefix = "/eos/user/b/bkronhei/rdf-boundary-d-eos-20261128-07976e27-b3a1344b"
env = os.environ.copy()
env["X509_USER_PROXY"] = subprocess.check_output(["/usr/bin/voms-proxy-info", "-path"], text=True).strip()

def call(argv, timeout=30):
    result = subprocess.run(argv, env=env, check=True, timeout=timeout, capture_output=True, text=True)
    return result.stdout.strip()

quota = call(["/usr/bin/xrdfs", eos, "spaceinfo", "/eos/user/b/bkronhei"])
free = int(next(line.split(":", 1)[1] for line in quota.splitlines() if line.startswith("Free:")))
total = sum(item["bytes"] for item in pin["plan"]["objects"].values())
if free < total:
    raise ValueError("Personal EOS has insufficient free space")
call(["/usr/bin/xrdfs", eos, "mkdir", prefix])
doc = {"endpoint":eos, "path":prefix, "free_before":free, "bytes_planned":total,
       "product_id":pin["plan"]["product_id"], "scope_id":pin["plan"]["scope_id"], "objects":{}}
for role in ("rows", "evidence", "source"):
    item = pin["plan"]["objects"][role]
    local = Path(item["local"])
    if local.stat().st_size != item["bytes"]:
        raise ValueError(f"Local pinned object changed: {role}")
    lfn = prefix + "/" + Path(item["lfn"]).name
    url = f"root://{eos}/{lfn}"
    print(f"Uploading {role}, {item['bytes']} bytes", flush=True)
    cp = ["/usr/bin/xrdcp", "--nopbar", "--posc", "--retry", "0", "--cksum", "adler32"]
    call([*cp, str(local), url], timeout=300)
    stat = call(["/usr/bin/xrdfs", eos, "stat", lfn])
    size = int(next(line.split(":", 1)[1] for line in stat.splitlines() if line.startswith("Size:")))
    if size != item["bytes"]:
        raise ValueError(f"EOS metadata size differs for {role}")
    print(f"Verifying {role} once via XRootD readback", flush=True)
    with tempfile.TemporaryDirectory(dir=root) as temp:
        back = Path(temp) / "readback"
        call([*cp, url, str(back)], timeout=300)
        with back.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if back.stat().st_size != size or digest != item["sha256"]:
            raise ValueError(f"EOS content SHA-256 differs for {role}")
    doc["objects"][role] = {"url":url,"lfn":lfn,"bytes":size,"sha256":digest,"stat":stat}
    (root / "placement.json").write_text(json.dumps(doc, indent=2) + "\n")
print("CERN_EOS_PLACEMENT_VERIFIED", flush=True)
