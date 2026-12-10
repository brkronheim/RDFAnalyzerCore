"""Stage verified ROOT bytes once and bind prepared tree intervals on local Linux storage.

Trust an independently accepted scope digest and import attestation. The stage belongs to
one cooperating controller account on a trusted local kernel/filesystem. Privileged actors,
malicious same-UID writers, storage bit rot and network filesystems are outside the
metadata-only lease guarantee. Reimport after relocation, reboot, or metadata changes.
A caller holding an independently pinned mount origin may reopen an ext4 or XFS
source across mount namespaces on that boot.
"""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
from tempfile import TemporaryDirectory

from campaign_closure import _validate, relative
from run_bundle import atomic_directory, content_digest, write_json

from .partition_store import ROOT_SELECT, VERSION, _encode, partition_id


def require(value, message):
    if not value:
        raise ValueError(message)


def digest_value(value):
    require(isinstance(value,str) and re.fullmatch("[0-9a-f]{64}",value), "Expected a lowercase SHA-256 pin")
    return value


def _ranges(intervals, entries):
    require(type(entries) is int and entries>0, "Expected a positive tree entry count")
    require(isinstance(intervals,(tuple,list)) and intervals,"Empty prepared range")
    out=[]
    for r in intervals:
        require(isinstance(r,(tuple,list)) and len(r)==2 and all(type(k) is int for k in r)
                and 0<=r[0]<r[1]<=entries,"Invalid half-open prepared entry range")
        require(not out or r[0]>=out[-1][1],"Overlapping or out-of-order prepared ranges")
        out.append(list(r))
    return out


def _scope(sample,era,tree,sha256,entries,size,ranges,authority):
    require(all(isinstance(k,str) and k for k in (sample,era,tree)),"Missing sample, era, or tree")
    require(type(size) is int and size>0,"Expected positive input size")
    return dict(schema="rdf-prepared-input-scope-v1",sample=sample,era=era,bytes=size,authority=authority,
                input=dict(sha256=digest_value(sha256),tree=tree,entries=entries,ranges=_ranges(ranges,entries)))


def campaign_input(campaign_dir, expected_release_id, member, *, ranges=None):
    """Resolve the member's scientific scope without rereading the campaign's archived data."""
    doc=_validate(json.loads((Path(campaign_dir)/"manifest.json").read_bytes()))
    require(doc["campaign_id"]==digest_value(expected_release_id),"Campaign differs from independently accepted release ID")
    dataset=doc["release"]["dataset"]
    files=[f for f in dataset["files"] if f["path"]==relative(member)]
    require(len(files)==1 and member in doc["files"],"Dataset member absent or ambiguous")
    f=files[0]
    require(all(f[k]==doc["files"][member][k] for k in ("sha256","bytes")),"Dataset/archive member identity mismatch")
    bounds=_ranges(sorted([p["first"],p["last"]] for p in dataset["partitions"] if p["file"]==member),f["events"])
    selected=bounds if ranges is None else _ranges(ranges,f["events"])
    # Adjacent released partitions can jointly cover one requested range.
    union=[]
    for a,b in bounds:
        if union and a==union[-1][1]:
            union[-1][1]=b
        else:
            union.append([a,b])
    require(all(any(low<=a and b<=high for low,high in union) for a,b in selected),
            "Requested range outside released dataset membership")
    return _scope(dataset["sample"],dataset["era"],f["tree"],f["sha256"],f["events"],f["bytes"],selected,
                  dict(kind="campaign-member",id=expected_release_id,member=member))


def operator_input(sha256,sample,era,tree,entries,size,ranges,authority_id):
    """Explicit operator-accepted content/range identity. The reference digest is provenance, not a signature."""
    return _scope(sample,era,tree,sha256,entries,size,ranges,
                  dict(kind="operator-pin",id=digest_value(authority_id)))


@contextmanager
def _pinned_ledger(ledger, expected_plan_digest):
    pin = digest_value(expected_plan_digest)
    with closing(sqlite3.connect(Path(ledger).resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        require(db.execute("PRAGMA user_version").fetchone()[0] == VERSION, "Unknown partition ledger")
        meta = dict(db.execute("SELECT key,value FROM meta"))
        h = hashlib.sha256()
        for row in db.execute(ROOT_SELECT):
            h.update(_encode(list(row)) + b"\n")
        require(h.hexdigest() == meta.get("plan_digest") == pin,
                "Ledger partitions differ from accepted sealed plan")
        yield db, meta["campaign_id"]


def _ledger_scope(row, campaign, pin, *, era, entries, size):
    pid, sample, file_id, start, stop, _ = row
    require(pid == partition_id(campaign, sample, file_id, start, stop), "Wrong partition identity")
    sha, tree = file_id.split("#", 1)
    return _scope(sample, era, tree, sha, entries, size, [[start, stop]],
                  dict(kind="sealed-partition-plan", id=pin, partition=pid, campaign=campaign))


def ledger_input(ledger, expected_plan_digest, partition, *, era, entries, size):
    """Resolve one root from an independently pinned sealed plan."""
    with _pinned_ledger(ledger, expected_plan_digest) as (db, campaign):
        row = db.execute("""SELECT partition_id,sample,file_id,start,stop,resource_class FROM partitions
                            WHERE parent_id IS NULL AND partition_id=?""", (partition,)).fetchone()
        require(row is not None, "Missing prepared root partition")
        return _ledger_scope(row, campaign, expected_plan_digest, era=era, entries=entries, size=size)


def ledger_inputs(ledger, expected_plan_digest, files):
    """Stream all root scopes after one plan verification.

    Map the controller's sha256#tree file ID to independently pinned era,
    size, and entries. The import subsequently checks the bytes and tree.
    """
    with _pinned_ledger(ledger, expected_plan_digest) as (db, campaign):
        for row in db.execute(ROOT_SELECT):
            yield _ledger_scope(row, campaign, expected_plan_digest, **files[row[2]])


def _validate_scope(scope):
    inp=scope["input"]
    authority=scope["authority"]
    fields={"campaign-member":{"id","member","kind"},"operator-pin":{"id","kind"},
            "sealed-partition-plan":{"id","partition","campaign","kind"}}
    require(set(authority)==fields.get(authority.get("kind")),"Invalid prepared input authority")
    digest_value(authority["id"])
    if authority["kind"]=="campaign-member":
        relative(authority["member"])
    if authority["kind"]=="sealed-partition-plan":
        digest_value(authority["partition"])
    require(scope==_scope(scope["sample"],scope["era"],inp["tree"],inp["sha256"],inp["entries"],
                          scope["bytes"],inp["ranges"],authority),"Unexpected prepared input scope fields")


def verify_scope(path, expected_scope_sha256):
    scope=json.loads(Path(path).read_bytes())
    require(content_digest(scope)==digest_value(expected_scope_sha256),"Prepared scope differs from independently accepted scope pin")
    _validate_scope(scope)
    return scope


def _local_mount(fd):
    mount_id = next(line.split()[1] for line in Path(f"/proc/self/fdinfo/{fd}").read_text().splitlines()
                    if line.startswith("mnt_id:"))
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        before, after = line.split(" - ", 1)
        fields = before.split()
        if fields[0] == mount_id:
            filesystem, source, _ = after.split()
            require(filesystem in {"ext2", "ext3", "ext4", "xfs", "tmpfs", "btrfs"},
                    f"Prepared input store requires trusted local storage; {filesystem} is unsupported")
            return {"filesystem": filesystem, "mount_id": mount_id,
                    "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                    "major_minor": fields[2], "root": fields[3], "mount_point": fields[4],
                    "mount_source": source}
    raise ValueError("Cannot establish local mount identity")


def _mount_identity(mount):
    return {key: mount[key] for key in ("filesystem", "mount_id", "boot_id")}


def _local_identity(fd):
    """Bind the lease to this boot and this local mount."""
    return _mount_identity(_local_mount(fd))


def local_mount_origin(path):
    """Read the underlying disk and mount identity from a held prepared input."""
    fd = os.open(_location(path), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        _staged_file(fd)
        origin = _local_mount(fd)
        require(origin["filesystem"] in {"ext4", "xfs"}, "Mount origins require ext4 or XFS")
        return origin
    finally:
        os.close(fd)


def mount_origins(stores):
    """Record same-host mount evidence for prepared source stores before dispatch."""
    origins = {}
    for store in stores:
        origin = local_mount_origin(Path(store) / "input.root")
        require(origins.setdefault(origin["mount_id"], origin) == origin,
                "Conflicting prepared source mount origins")
    require(origins, "No prepared source mounts were provided")
    return {"schema": "rdf-prepared-mount-origins-v1", "origins": origins}


def open_mount_origins(path, expected):
    """Read the execute-side mount evidence using its independently supplied pin."""
    doc = json.loads(Path(path).read_bytes())
    require(content_digest(doc) == digest_value(expected), "Prepared source mount origins differ from their pin")
    require(isinstance(doc, dict) and set(doc) == {"schema", "origins"} and
            doc["schema"] == "rdf-prepared-mount-origins-v1" and isinstance(doc["origins"], dict) and doc["origins"],
            "Unsupported prepared source mount origins")
    return doc["origins"]


def _check_source_mount(fd, recorded, mount_origins):
    actual = _local_mount(fd)
    if _mount_identity(actual) == recorded:
        return
    origin = None if mount_origins is None else mount_origins.get(recorded["mount_id"])
    require(isinstance(origin, dict) and actual["filesystem"] in {"ext4", "xfs"} and
            origin == dict(actual, mount_id=recorded["mount_id"]) and _mount_identity(origin) == recorded,
            "Prepared source filesystem or boot changed; reimport source")


def _location(path):
    path=Path(path).absolute()
    require(path==path.resolve(),f"Ambiguous or symbolic input path: {path}")
    return path


def _snapshot(st):
    return dict(dev=st.st_dev,inode=st.st_ino,size=st.st_size,uid=st.st_uid,mode=st.st_mode,
                links=st.st_nlink,mtime_ns=st.st_mtime_ns,ctime_ns=st.st_ctime_ns)


def _staged_file(fd):
    s=os.fstat(fd)
    require(stat.S_ISREG(s.st_mode) and stat.S_IMODE(s.st_mode)==0o400 and s.st_uid==os.getuid()
            and s.st_nlink==1,"Prepared file permissions, ownership, or hardlink count changed")
    return _snapshot(s)


def _check_dir(path):
    s=path.lstat()
    require(stat.S_ISDIR(s.st_mode) and stat.S_IMODE(s.st_mode)==0o700 and s.st_uid==os.getuid(),
            "Prepared input store must be a controller-owned private directory")
    return [s.st_dev,s.st_ino]


def _tree_entries(path,tree):
    import uproot
    with uproot.open(str(path)) as source:
        require(tree in source and source[tree].classname in ("TTree","TNtuple","TNtupleD"),
                f"Missing required ROOT tree {tree}")
        return int(source[tree].num_entries)


def _import_input(source, store, scope, tree_entries, binding):
    source,store=_location(source),_location(store)
    with atomic_directory(store) as stage:
        dir_identity=_check_dir(stage)
        staged=stage/"input.root"
        digest=hashlib.sha256()
        src_fd=os.open(source,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
        with os.fdopen(src_fd,"rb") as src, staged.open("xb") as out:
            original=os.fstat(src.fileno())
            require(stat.S_ISREG(original.st_mode) and original.st_size==scope["bytes"],"Wrong source type or size")
            mount=_local_identity(out.fileno())
            for block in iter(lambda:src.read(1024*1024),b""):
                digest.update(block)
                out.write(block)
            out.flush()
            os.fchmod(out.fileno(),0o400)
            os.fsync(out.fileno())
            require(_snapshot(os.fstat(src.fileno()))==_snapshot(original),"Source changed during verified import")
        require(digest.hexdigest()==scope["input"]["sha256"],"Source bytes differ from accepted input SHA-256")
        with staged.open("rb") as stream:
            token=_staged_file(stream.fileno())
            expected=scope["input"]
            count=(tree_entries or _tree_entries)(staged,expected["tree"])
            require(type(count) is int and count==expected["entries"],"Observed tree entry count differs from accepted scope")
            require(_staged_file(stream.fileno())==token,"Staged input changed during tree verification")
        record=dict(**binding,mount=mount,
                    directory=dir_identity,file=token,source_hash_passes=1,source_bytes_hashed=scope["bytes"])
        write_json(stage/"attestation.json",record)
    return content_digest(record)


def prepare_input(source, store, scope, *, tree_entries=None):
    """Import a legacy range-scoped input. New partition sets use prepare_source."""
    _validate_scope(scope)
    return _import_input(source, store, scope, tree_entries, {
        "schema": "rdf-local-prepared-input-v1", "scope_sha256": content_digest(scope),
    })


def source_identity(scope):
    """Stable file/tree identity, independent of ranges, replicas and import location."""
    return {"schema": "rdf-prepared-source-v1", "bytes": scope["bytes"],
            **{name: scope["input"][name] for name in ("sha256", "tree", "entries")}}


def prepare_source(source, store, scope, *, tree_entries=None):
    """Copy and verify one input file/tree. Retain the returned local attestation pin."""
    _validate_scope(scope)
    descriptor = source_identity(scope)
    return _import_input(source, store, scope, tree_entries, {
        "schema": "rdf-local-prepared-source-v1", "source": descriptor,
        "prepared_source_id": content_digest(descriptor),
    })


@dataclass(frozen=True)
class InputLease:
    path: Path
    fd: int
    record: dict
    source_record: dict | None = None

    @property
    def fd_path(self):
        return f"/proc/self/fd/{self.fd}"

    def check(self):
        guard = self.record if self.source_record is None else self.source_record
        require(_check_dir(self.path.parent)==guard["directory"],"Prepared store directory replaced")
        require(_staged_file(self.fd)==guard["file"]==_snapshot(self.path.lstat()),
                "Prepared input inode, contents or timestamps changed")


@contextmanager
def open_prepared(store, expected_attestation, scope):
    """Hold a verified read-only descriptor; pass it to the worker with pass_fds and use fd_path in fileList."""
    _validate_scope(scope)
    store=_location(store)
    directory=_check_dir(store)
    attestation=_location(store/"attestation.json")
    record=json.loads(attestation.read_bytes())
    require(content_digest(record)==digest_value(expected_attestation),"Prepared attestation differs from controller pin")
    require(record["schema"]=="rdf-local-prepared-input-v1" and record["scope_sha256"]==content_digest(scope)
            and record["directory"]==directory,"Prepared store belongs to a different scientific or filesystem scope")
    path=store/"input.root"
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    try:
        require(record["mount"]==_local_identity(fd),"Prepared filesystem or boot changed; reimport source")
        lease=InputLease(path,fd,record)
        lease.check()
        try:
            yield lease
        finally:
            lease.check()
    finally:
        os.close(fd)


def _range_record(scope, source_record):
    # The full scope, including plan authority, is pinned independently in
    # each request and artifact. Surviving roots can retain this range lease.
    authority = {k: v for k, v in scope["authority"].items() if k != "id"}
    return {"schema": "rdf-prepared-range-lease-v2",
            "range_scope_sha256": content_digest(dict(scope, authority=authority)),
            "prepared_source_id": source_record["prepared_source_id"],
            "source_attestation_id": content_digest(source_record)}


def verify_range_record(record, source_record, scope):
    """Check the portable part of the lease chain, including archived captures."""
    _validate_scope(scope)
    require(scope["authority"]["kind"] == "sealed-partition-plan" and len(scope["input"]["ranges"]) == 1,
            "Shared source requires one controller root range")
    descriptor = source_identity(scope)
    authority = scope["authority"]
    start, stop = scope["input"]["ranges"][0]
    file_id = f"{descriptor['sha256']}#{descriptor['tree']}"
    require(authority["partition"] == partition_id(authority["campaign"], scope["sample"], file_id, start, stop),
            "Range lease partition does not match its source and interval")
    require(source_record["schema"] == "rdf-local-prepared-source-v1"
            and source_record["source"] == descriptor
            and source_record["prepared_source_id"] == content_digest(descriptor)
            and source_record["file"]["size"] == source_record["source_bytes_hashed"] == scope["bytes"]
            and source_record["source_hash_passes"] == 1,
            "Prepared source differs from the accepted file and tree")
    expected = _range_record(scope, source_record)
    if record.get("schema") == "rdf-prepared-range-lease-v1":
        # Support captures from the first shared-source receipt format.
        expected.pop("range_scope_sha256")
        expected.update(schema="rdf-prepared-range-lease-v1", scope_sha256=content_digest(scope))
    require(record == expected, "Range lease does not bind this source and scope")


@contextmanager
def _open_shared_source(store, source_pin, scope, record=None, *, mount_origins=None):
    store = _location(store)
    try:
        directory = _check_dir(store)
        proof = json.loads(_location(store / "attestation.json").read_bytes())
    except OSError as error:
        raise ValueError(f"Prepared source store is unavailable at {store}: {error}") from error
    require(content_digest(proof) == digest_value(source_pin) and proof["directory"] == directory,
            "Prepared source attestation differs from its pin or location")
    if record is None:
        record = _range_record(scope, proof)
    verify_range_record(record, proof, scope)
    path = store / "input.root"
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError as error:
        raise ValueError(f"Prepared source is unavailable at {path}: {error}") from error
    try:
        _check_source_mount(fd, proof["mount"], mount_origins)
        lease = InputLease(path, fd, record, proof)
        lease.check()
        try:
            yield lease
        finally:
            lease.check()
    finally:
        os.close(fd)


def create_range_lease(store, source_pin, scope):
    """Bind one independently authorized range to a live verified source, without reading its bytes."""
    with _open_shared_source(store, source_pin, scope) as held:
        return held.record


@contextmanager
def open_range_lease(store, record, expected_lease, scope, *, mount_origins=None):
    """Hold a verified range, optionally using an independently pinned mount origin."""
    require(content_digest(record) == digest_value(expected_lease), "Range lease differs from its pin")
    with _open_shared_source(store, record["source_attestation_id"], scope, record=record,
                             mount_origins=mount_origins) as held:
        yield held


@contextmanager
def verify_source(source,scope,*,tree_entries=None,local_dir=None):
    """One-hash fallback. A temporary private snapshot separates reads from any mutable input replica."""
    with TemporaryDirectory(dir=local_dir) as temp:
        store=Path(temp)/"verified-source"
        pin=prepare_input(source,store,scope,tree_entries=tree_entries)
        with open_prepared(store,pin,scope) as lease:
            yield lease


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest="command",required=True)
    campaign=sub.add_parser("campaign-scope",help="Extract a bounded scope from an independently pinned campaign")
    for key in ("campaign","release_id","member","out"):
        campaign.add_argument(key)
    direct=sub.add_parser("file-scope",help="Record a separately accepted content pin for a development input")
    for key in ("sha256","sample","era","tree"):
        direct.add_argument(key)
    direct.add_argument("entries",type=int)
    direct.add_argument("bytes",type=int)
    direct.add_argument("out")
    direct.add_argument("--authority-id",required=True)
    for ap in (direct,campaign):
        ap.add_argument("--range",dest="ranges",nargs=2,type=int,action="append",metavar=("START","STOP"),
                        required=(ap is direct),help="Prepared half-open tree entry interval; repeat for multiple intervals")
    ledger=sub.add_parser("ledger-scope",help="Resolve a prepared root range from its independently pinned controller plan")
    for key in ("ledger","plan_id","partition","era"):
        ledger.add_argument(key)
    ledger.add_argument("entries",type=int)
    ledger.add_argument("bytes",type=int)
    ledger.add_argument("out")
    for command in ("import", "import-source"):
        stage = sub.add_parser(command, help="Stage verified input bytes in a private local store")
        for key in ("source", "store", "scope", "scope_id"):
            stage.add_argument(key)
    bind = sub.add_parser("bind-range", help="Bind a pinned controller range to a verified source")
    for key in ("store", "source_pin", "scope", "scope_id", "out"):
        bind.add_argument(key)
    origins = sub.add_parser("mount-origins", help="Pin source mount evidence for same-host execution")
    origins.add_argument("out")
    origins.add_argument("stores", nargs="+")
    args=parser.parse_args(argv)
    if args.command == "mount-origins":
        doc = mount_origins(args.stores)
        write_json(args.out, doc)
        print(content_digest(doc))
        return
    if args.command in ("import", "import-source", "bind-range"):
        scope = verify_scope(args.scope, args.scope_id)
        if args.command == "bind-range":
            record = create_range_lease(args.store, args.source_pin, scope)
            write_json(args.out, record)
            print(content_digest(record))
        else:
            prepare = prepare_source if args.command == "import-source" else prepare_input
            print(prepare(args.source, args.store, scope))
        return
    if args.command=="campaign-scope":
        scope=campaign_input(args.campaign,args.release_id,args.member,ranges=args.ranges)
    elif args.command=="ledger-scope":
        scope=ledger_input(args.ledger,args.plan_id,args.partition,era=args.era,entries=args.entries,size=args.bytes)
    else:
        scope=operator_input(args.sha256,args.sample,args.era,args.tree,args.entries,args.bytes,args.ranges,args.authority_id)
    write_json(args.out,scope)
    print(content_digest(scope))


if __name__=="__main__":
    main()
