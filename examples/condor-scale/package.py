"""Archive the committed stdlib-only real Condor qualification; no scheduler operations."""
import argparse
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tarfile

ROOT = Path(__file__).resolve().parents[2]
FILES = ["examples/condor-scale/"+n for n in ("qualify.py","worker.py","README.md")]
FILES += ["core/python/rdfproduction/"+n+".py" for n in
          ("__init__","condor_window","control_fixture","partition_store","partition_artifact","partition_publication")]


def pack(dest):
    rev = subprocess.check_output(["git","-C",str(ROOT),"rev-parse","HEAD"],text=True).strip()
    with tarfile.open(dest,"x:gz") as out:
        def add(name,data):
            info=tarfile.TarInfo("rdf-condor-qualification/"+name)
            info.size=len(data)
            out.addfile(info,io.BytesIO(data))
        hashes={}
        for name in FILES:
            data=subprocess.check_output(["git","-C",str(ROOT),"show",f"{rev}:{name}"])
            add(name,data)
            hashes[name]=hashlib.sha256(data).hexdigest()
        add("SOURCE.json",json.dumps(dict(revision=rev,sha256=hashes),indent=2,sort_keys=True).encode())
    print(hashlib.sha256(dest.read_bytes()).hexdigest(),dest)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("archive",type=Path)
    pack(p.parse_args().archive)
