"""Stage the qualified five-tree runtime and frozen Python archive from a verified DY release."""
import argparse
import json
from pathlib import Path
import shutil

NAMES=("root","Python","tbb","vdt","xxHash")


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dy_environment",type=Path)
    parser.add_argument("stage",type=Path)
    a=parser.parse_args()
    old, new=a.dy_environment, a.stage/"environment"
    new.mkdir(parents=True,exist_ok=True)
    runtime=json.loads((old/"runtime.json").read_text())
    runtime["prefixes"]={name:runtime["prefixes"][name] for name in NAMES}
    paths=list(runtime["prefixes"].values())
    env=runtime["environment"]
    env["CMAKE_PREFIX_PATH"]=":".join(paths)
    env["LD_LIBRARY_PATH"]=":".join(path+"/lib" for path in paths)
    env["PYTHONPATH"]="/work/environment/python:"+runtime["prefixes"]["root"]+"/lib"
    env.pop("XROOTD_ROOT",None)
    external=json.loads((old/"external.json").read_text())
    external["catalogs_at_release"].pop("cms.cern.ch",None)
    external["packages"]={name:external["packages"][name] for name in NAMES}
    for filename,doc in (("runtime.json",runtime),("external.json",external)):
        (new/filename).write_text(json.dumps(doc,sort_keys=True,indent=2)+"\n")
    for name in ("controller-site.json","controller-site.tar.gz","unpack_controller.py"):
        shutil.copyfile(old/name,new/name)
    source=Path(__file__).resolve()
    for name in ("isolate.py","verify.py"):
        shutil.copyfile(source.parents[3]/"scripts/campaign_runtime"/name,new/name)
    site=a.stage/"site"
    site.mkdir(exist_ok=True)
    for name in ("launch.py","probe.py"):
        shutil.copyfile(source.parent/name,site/name)


if __name__=="__main__":
    main()
