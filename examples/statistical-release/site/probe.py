"""Executed inside the isolated release runtime by launch.py."""
import json
from pathlib import Path
import os
import socket
import subprocess
import sys


def isolation(marker):
    interfaces = sorted(name for _,name in socket.if_nameindex())
    if set(interfaces)-{"lo"}:
        raise ValueError(f"Unexpected network interfaces: {interfaces}")
    for path in (marker, "/afs/cern.ch", "/cvmfs/cms-griddata.cern.ch"):
        if Path(path).exists():
            raise ValueError(f"Host path visible in release: {path}")
    mount_modes = {}
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        fields = line.split()
        if fields[4] in {"/campaign","/work"}:
            mount_modes[fields[4]]=fields[5].split(",")[0]
    if mount_modes != {"/campaign":"ro","/work":"rw"}:
        raise ValueError(f"Unexpected release mounts: {mount_modes}")
    return dict(network_interfaces=interfaces, mount_modes=mount_modes,
                private_host_tmp=True, ambient_resource_paths_hidden=True)


def software():
    import ROOT
    import numpy
    import uproot

    expected=json.loads(Path("/campaign/environment/controller-site.json").read_text())
    versions = dict(python=sys.version.split()[0], root=ROOT.gROOT.GetVersion(),
                    compiler=subprocess.check_output(["g++","-dumpfullversion"],text=True).strip(),
                    numpy=numpy.__version__, uproot=uproot.__version__)
    for name, value in dict(python=expected["python"],root="6.40.04", compiler="11.5.0",
                            numpy=expected["distributions"]["numpy"],
                            uproot=expected["distributions"]["uproot"]).items():
        if versions[name]!=value:
            raise ValueError(f"{name} requires {value}; found {versions[name]}")
    prefix=subprocess.check_output(["root-config","--prefix"],text=True).strip()
    if prefix!=os.environ["ROOTSYS"]:
        raise ValueError(f"Unexpected ROOT installation: {prefix}")
    for mod in numpy,uproot:
        if Path("/work/environment/python") not in Path(mod.__file__).resolve().parents:
            raise ValueError(f"Unexpected imported module: {mod.__file__}")
    ROOT.TH1D("probe","",1,0.,1.).Fill(.5)
    return versions


if __name__=="__main__":
    print(json.dumps(isolation(sys.argv[2]) if sys.argv[1:2]==["--isolation"] else software()))
