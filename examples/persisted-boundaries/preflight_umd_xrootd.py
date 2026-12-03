"""Prepare the released DY Boundary D inputs and check UMD storage metadata."""
import argparse
import gzip
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import tarfile
import tempfile

from rdfproduction.joint_rows import open_request, read, verify
from run_bundle import atomic_directory, content_digest, file_digest, write_json


HOST = "hepcms-rubin.umd.edu"
SITE = "T3_US_UMD"
ENDPOINT = "hepcms-se2.umd.edu:1094"
CATALOG = Path("/cvmfs/cms.cern.ch/SITECONF/local/storage.json")
CONTROL = "/store/user/bkronhei/test.root"
USER_AREA = "/store/user/bkronhei"
LOCAL = Path("/data/users/bkronhei")
SCHEMA = "rdf-umd-boundary-d-preflight-v1"
EDIT = "2,1,1,*,3"
ROW = "native/rows.root"


def site_catalog():
    if socket.getfqdn() != HOST:
        raise ValueError(f"Use the configured Rubin host {HOST}")
    volume, = (row for row in read(CATALOG) if row["site"] == SITE and row["volume"] == "UMD_HADOOP")
    protocols = {row["protocol"]: row for row in volume["protocols"]}
    for name, access, prefix in (("XRootD", "global-ro", f"root://{ENDPOINT}/"),
                                 ("WebDAV", "global-rw", f"davs://{ENDPOINT}/"),
                                 ("file", "site-rw", "file:/mnt/hadoop/cms")):
        if (protocols[name]["access"], protocols[name]["prefix"]) != (access, prefix):
            raise ValueError(f"Site catalog changed for {name}. Confirm the current route with UMD")
    return file_digest(CATALOG)


def preview_store(path):
    parent = path.resolve().parent
    if not parent.is_relative_to(LOCAL) or shutil.disk_usage(parent).free < 2 * 1024**3:
        raise ValueError("Choose a fresh result path under the Rubin /data user area with 2 GiB free")
    with tempfile.TemporaryFile(dir=parent):
        pass


def archive_attestation(product, release, destination):
    # One compact object for all sidecars, published separately from the TTree.
    members = {"product.json", *release["files"]} - {ROW}
    with destination.open("xb") as output, gzip.GzipFile(filename="", mode="wb", fileobj=output, mtime=0) as stream:
        with tarfile.open(fileobj=stream, mode="w|") as archive:
            for name in sorted(members):
                data = (product / name).read_bytes()
                unchanged = (json.loads(data) == release if name == "product.json" else
                             hashlib.sha256(data).hexdigest() == release["files"][name])
                if not unchanged:
                    raise ValueError(f"Published Boundary D member changed while archiving: {name}")
                item = tarfile.TarInfo(name)
                item.size = len(data)
                item.mode = 0o444
                archive.addfile(item, BytesIO(data))


def prepare(local_plan_path, expected, out):
    catalog = site_catalog()
    preview_store(out)
    local = read(local_plan_path)
    spec = local["plan"]
    if expected != local["plan_id"] or expected != content_digest(spec):
        raise ValueError("Local qualification plan does not match its pin")
    product = Path(spec["product"]).resolve(strict=True)
    release = verify(product, expected=spec["product_id"], request=spec["request"])
    with (open_request(spec["request"]) as (request, cfg, scope, lease),
          atomic_directory(out) as staging):
        source_sha = scope["input"]["sha256"]
        product_id = release["product_id"]
        if spec["site"] != HOST or spec["edit"] != EDIT or spec["slots"] != 1 or int(cfg["threads"]) != 1:
            raise ValueError("The remote comparison requires the qualified one-slot holdout")
        if scope["input"]["ranges"] != [[0, 20000]] or release["scope_id"] != request["scope_id"]:
            raise ValueError("The released product and fresh worker must cover the qualified DY range")
        sidecars = staging / f"evidence-{product_id[:12]}.tar.gz"
        archive_attestation(product, release, sidecars)
        # The source identity comes from its existing descriptor lease and input attestation.
        # Only the release sidecars and rows were hashed in this operation.
        prefix = f"{USER_AREA}/rdf-boundary-d-20261128-{source_sha[:8]}-{product_id[:8]}"
        row_sha = release["files"][ROW]
        objects = {
            "source": (lease.path, f"DY-{source_sha[:12]}.root", scope["bytes"], source_sha),
            "rows": (product / ROW, f"rows-{row_sha[:12]}.root", (product / ROW).stat().st_size, row_sha),
            "evidence": (out.resolve() / sidecars.name, sidecars.name, sidecars.stat().st_size, file_digest(sidecars)),
        }
        plan = {
            "schema": SCHEMA, "catalog_sha256": catalog, "site": SITE,
            "endpoint": ENDPOINT, "local_plan_id": expected,
            "edit": EDIT, "slots": 1, "entries": scope["input"]["ranges"],
            "scope_id": request["scope_id"], "product_id": product_id,
            "local_source_import_id": request["store_id"],
            "objects": {
                role: {"local": str(path), "lfn": f"{prefix}/{name}", "bytes": size, "sha256": sha,
                       "read": f"root://{ENDPOINT}/{prefix}/{name}", "stage": f"davs://{ENDPOINT}{prefix}/{name}"}
                for role, (path, name, size, sha) in objects.items()
            },
        }
        pins = {"plan": plan, "plan_id": content_digest(plan)}
        write_json(staging / "plan.json", pins)
    return pins


def read_plan(path, expected):
    document = read(path)
    spec = document["plan"]
    if document["plan_id"] != expected or content_digest(spec) != expected:
        raise ValueError("Preflight plan differs from its external pin")
    if (spec["schema"], spec["site"], spec["endpoint"], spec["edit"], spec["slots"], spec["entries"]) != (
            SCHEMA, SITE, ENDPOINT, EDIT, 1, [[0, 20000]]):
        raise ValueError("Unexpected UMD preflight scope")
    if set(spec["objects"]) != {"source", "rows", "evidence"}:
        raise ValueError("Incomplete or excessive remote object inventory")
    for item in spec["objects"].values():
        if not re.fullmatch(re.escape(USER_AREA) + r"/rdf-boundary-d-20261128-[0-9a-f]{8}-[0-9a-f]{8}/[A-Za-z0-9.-]+",
                            item["lfn"]):
            raise ValueError("Object is outside the qualification namespace")
        if item["read"] != f"root://{ENDPOINT}/{item['lfn']}" or item["stage"] != f"davs://{ENDPOINT}{item['lfn']}":
            raise ValueError("Object route differs from the UMD storage catalog")
        if type(item["bytes"]) is not int or item["bytes"] <= 0 or not re.fullmatch(r"[0-9a-f]{64}", item["sha256"]):
            raise ValueError("Missing object size or content identity")
    return spec


def command(argv, env=None):
    try:
        result = subprocess.run(argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                check=False, text=True, timeout=10)
    except subprocess.TimeoutExpired:
        return {"exit": 124, "output": "metadata timeout"}
    return {"exit": result.returncode, "output": result.stdout.strip()}


def metadata(spec, env, *, staged=False):
    checks = {}
    if not staged:
        control = command(["/usr/bin/xrdfs", ENDPOINT, "stat", CONTROL], env)
        checks["xrootd_control"] = control
        if control["exit"] != 0:
            checks["webdav_control"] = command(["/usr/bin/gfal-stat", f"davs://{ENDPOINT}{CONTROL}"], env)
            # DAV metadata access establishes neither native reads nor staging rights.
            return "BLOCKED_XROOTD_ACCESS", checks
    for name, item in spec["objects"].items():
        info = command(["/usr/bin/xrdfs", ENDPOINT, "stat", item["lfn"]], env)
        size = re.search(r"^\s*Size:\s*(\d+)", info["output"], re.M)
        checks[name] = {**info, "size_matches": bool(size and int(size[1]) == item["bytes"])}
    if any(checks[name]["exit"] or not checks[name]["size_matches"] for name in spec["objects"]):
        return "BLOCKED_REMOTE_OBJECTS", checks
    return "REMOTE_BYTE_IDENTITY_REQUIRED", checks


def preflight(spec, plan_id, receipt, *, staged=False):
    if receipt.exists():
        raise ValueError("Use a fresh preflight receipt path")
    if site_catalog() != spec["catalog_sha256"]:
        raise ValueError("The site catalog changed after preparation")
    preview_store(receipt)
    env = os.environ.copy()
    # Keep discovery of the existing proxy local and out of recorded command output.
    if int(subprocess.check_output(["/usr/bin/voms-proxy-info", "-timeleft"], text=True)) < 300:
        raise ValueError("An unexpired CMS proxy with at least five minutes remaining is required")
    if "cms" not in subprocess.check_output(["/usr/bin/voms-proxy-info", "-vo"], text=True).split():
        raise ValueError("The active proxy has no CMS VO attribute")
    env["X509_USER_PROXY"] = subprocess.check_output(["/usr/bin/voms-proxy-info", "-path"], text=True).strip()
    status, checks = metadata(spec, env, staged=staged)
    report = {"status": status, "plan_id": plan_id, "host": HOST, "endpoint": ENDPOINT,
              "client": command(["/usr/bin/xrdcp", "--version"])["output"],
              "checks": checks, "full_source_scans": 0, "workers_started": 0}
    write_json(receipt, report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    choices = parser.add_subparsers(dest="action", required=True)
    setup = choices.add_parser("prepare", help="Prepare local evidence and prospective URLs without endpoint access")
    setup.add_argument("--local-plan", type=Path, required=True)
    setup.add_argument("--output", type=Path, required=True)
    setup.add_argument("--expect", required=True)
    for action in ("show-plan", "preflight"):
        cmd = choices.add_parser(action)
        cmd.add_argument("--plan", type=Path, required=True)
        cmd.add_argument("--expect", required=True)
        if action == "preflight":
            cmd.add_argument("--receipt", type=Path, required=True)
            cmd.add_argument("--staged", action="store_true",
                             help="Check the exact three planned objects after site-supported placement")
    args = parser.parse_args()
    try:
        if args.action == "prepare":
            print(prepare(args.local_plan, args.expect, args.output)["plan_id"])
        else:
            spec = read_plan(args.plan, args.expect)
            if args.action == "show-plan":
                print(json.dumps(spec, indent=2))
            else:
                report = preflight(spec, args.expect, args.receipt, staged=args.staged)
                print(json.dumps(report, indent=2))
                return 2
    except (OSError, KeyError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(2, f"UMD metadata preflight stopped: {error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
