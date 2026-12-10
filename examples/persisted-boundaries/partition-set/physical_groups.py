"""Serial experiment: transport the existing immutable D rows in stored ZIP groups."""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import resource
import shutil
import socket
import stat as statmod
import subprocess
import tempfile
import time
import zipfile

from serial_eos import (ENDPOINT, PIN, PROJECTOR, call, canonical, read, require, save, sha, stat)

SIZES = (5, 10)
PREFIX = "/eos/user/b/bkronhei/rdf-boundary-d-grouped-20261128-" + PIN[:12]
CP = ["/usr/bin/xrdcp", "--nopbar", "--posc", "--retry", "0", "--cksum", "adler32"]


def source(base):
    index = base / "index-v1"
    doc = read(index/"index.json")
    require(canonical({k:v for k,v in doc.items() if k!="index_id"}) == doc["index_id"] == PIN, "Wrong dataset")
    require(all(sha(index/k)==v for k,v in doc["files"].items()), "Changed index")
    members = []
    local = {}
    for line in (index/"members.jsonl").read_text().splitlines():
        m=json.loads(line)
        pid=m["partition"][0]
        p=base/m["locator"]/"native/rows.root"
        require(p.resolve()==p and p.is_relative_to(base) and m["status"]=="accepted" and
                m["rows_sha256"]==sha(p) and pid not in local,"Changed accepted data")
        members.append({"id":pid,"sha256":m["rows_sha256"],"bytes":p.stat().st_size})
        local[pid]=p
    require(len(members)==10 and sum(x["bytes"] for x in members)==715867,"Unexpected cohort")
    return members, local


def deterministic_pack(path, members, local):
    with zipfile.ZipFile(path,"x",allowZip64=False) as f:
        for m in members:
            data=local[m["id"]].read_bytes()
            require(len(data)==m["bytes"] and hashlib.sha256(data).hexdigest()==m["sha256"], "Changed group member")
            info=zipfile.ZipInfo(m["id"]+".root", date_time=(1980,1,1,0,0,0))
            info.compress_type=zipfile.ZIP_STORED
            info.create_system=3
            info.external_attr=(statmod.S_IFREG|0o600)<<16
            f.writestr(info,data)


def extract(path, group, target):
    require(path.stat().st_size==group["bytes"] and sha(path)==group["sha256"],"Group size or SHA-256 mismatch")
    with zipfile.ZipFile(path) as archive:
        entries=archive.infolist()
        require(len(entries)==len(group["members"]),"Group cardinality mismatch")
        for z,m in zip(entries,group["members"]):
            # The output filename comes only from the sealed membership.
            require(z.filename==m["id"]+".root" and z.compress_type==zipfile.ZIP_STORED and
                    z.file_size==z.compress_size==m["bytes"] and z.flag_bits&1==0 and
                    statmod.S_ISREG(z.external_attr>>16),"Unexpected ZIP member, order, type or size")
            dest=target/(m["id"]+".root")
            with archive.open(z) as reader, dest.open("xb") as output:
                shutil.copyfileobj(reader,output,length=65536)
            require(sha(dest)==m["sha256"],"Extracted row differs from release")


def shapes(base, path):
    import ROOT
    plan=read(base.parent/"facility/plan.json")["plan"]
    comp=Path(plan["comparator"])
    require(sha(comp)==plan["comparator_sha256"],"Comparator changed")
    module=importlib.util.spec_from_file_location("compare",comp)
    c=importlib.util.module_from_spec(module)
    module.loader.exec_module(c)
    with ROOT.TFile.Open(str(path)) as f:
        return (json.loads(str(f.Get("__vjet_joint_schema_v1").GetString())),
                *(c.histogram_signature(f.Get(k)) for k in ("vjet_joint_count","vjet_joint_sumw")))


def negatives(archive, group, work):
    import copy
    bad=copy.deepcopy(group)
    bad["members"].reverse()
    try:
        extract(archive,bad,work)
    except ValueError:
        pass
    else:
        raise RuntimeError("Reordered physical membership was accepted")
    bad=copy.deepcopy(group)
    bad["sha256"]="0"*64
    try:
        extract(archive,bad,work)
    except ValueError:
        return
    raise RuntimeError("Wrong group checksum was accepted")


def run(base):
    members, local=source(base)
    out=base/"grouped-eos"
    out.mkdir(mode=0o700)
    index=base/"index-v1"
    projector=base/"native-tools/projector"
    require(sha(projector)==PROJECTOR,"Projector changed")
    ref=base/"bench-local/native-10-0/joint.root"
    expected=shapes(base,ref)
    witness=read(base/"bench-local/aggregate-holdout/result/replay.json")
    by_part=[json.loads(line) for line in
             (base/"bench-local/aggregate-holdout/result/partition-witnesses.jsonl").read_text().splitlines()]
    require(witness["index_id"]==PIN and [r["partition_id"] for r in by_part]==[r["id"] for r in members],
            "Invalid reference generation")
    staged={}
    groups={}
    t=time.monotonic()
    for size in SIZES:
        group_list=[]
        for offset in range(0,len(members),size):
            seq=members[offset:offset+size]
            label=f"group-{size}-{offset:02d}"
            path=out/(label+".zip")
            deterministic_pack(path,seq,local)
            group={"members":seq,"sha256":sha(path),"bytes":path.stat().st_size}
            group_list.append(label)
            staged[label]=group
        groups[str(size)]=group_list
    require(len(staged)==3 and sum(g["bytes"] for g in staged.values())<=1_450_000,"Group transfer budget exceeded")
    negatives(out/"group-10-00.zip",staged["group-10-00"],out)
    manifest={"format":"ZIP_STORED","index_id":PIN,"groups":staged,"layouts":groups}
    group_id=canonical(manifest)
    save(out/"manifest.json",{"placement_input_id":group_id,**manifest})
    report={"scientific_index_id":PIN,"physical_manifest_id":group_id,"pack_wall_s":time.monotonic()-t,
            "sequential_workers":1,"slots":1,"cpu":27,"projector_sha256":PROJECTOR,
            "physics_reference_sha256":sha(ref),"negative_controls":["wrong group hash","permuted member layout"],
            "namespace":PREFIX,"placement":{},"trials":[]}
    env=dict(os.environ)
    require(int(call(["/usr/bin/voms-proxy-info","-timeleft"],env))>420,"Insufficient proxy lifetime")
    env["X509_USER_PROXY"]=call(["/usr/bin/voms-proxy-info","-path"],env)
    env.update(XRD_REQUESTTIMEOUT="15",XRD_CONNECTIONWINDOW="5",XRD_CONNECTIONRETRY="1")
    quota=call(["/usr/bin/xrdfs",ENDPOINT,"spaceinfo",PREFIX.rsplit("/",1)[0]],env)
    free=int(next(x.split(":",1)[1] for x in quota.splitlines() if x.startswith("Free:")))
    require(free>=sum(x["bytes"] for x in staged.values()),"Insufficient personal quota")
    call(["/usr/bin/xrdfs",ENDPOINT,"mkdir",PREFIX],env)
    report.update(status="PLACING",quota_free_before=free)
    save(out/"experiment.json",report)
    for name,g in staged.items():
        lfn=PREFIX+"/"+name+"-"+g["sha256"][:12]+".zip"
        uri=f"root://{ENDPOINT}/{lfn}"
        call([*CP,str(out/(name+".zip")),uri],env,45)
        attrs=stat(lfn,env)
        require(int(attrs["Size"])==g["bytes"],"Remote size mismatch")
        with tempfile.TemporaryDirectory(dir=out) as work:
            back=Path(work)/"readback"
            call([*CP,uri,str(back)],env,45)
            require(sha(back)==g["sha256"] and back.stat().st_size==g["bytes"],"Remote group readback differs")
        report["placement"][name]={"lfn":lfn,"url":uri,"stat":attrs,"readback_sha256":g["sha256"],"bytes":g["bytes"]}
        save(out/"experiment.json",report)
        print("GROUP_PLACED",name,g["bytes"],flush=True)
    report["status"]="PLACED_VERIFIED"
    save(out/"experiment.json",report)
    for size in SIZES:
        labels=groups[str(size)]
        w=out/f"layout-{size}"
        w.mkdir()
        for label in labels:
            obj=report["placement"][label]
            require(stat(obj["lfn"],env)==obj["stat"],"EOS group changed since placement")
        with tempfile.TemporaryDirectory(dir=w) as tmp:
            work=Path(tmp)
            total_start=time.monotonic()
            cpu_start=time.process_time()
            r0=resource.getrusage(resource.RUSAGE_CHILDREN)
            get_s=unpack_s=0.
            for label in labels:
                g=staged[label]
                zipped=work/(label+".zip")
                t=time.monotonic()
                call([*CP,report["placement"][label]["url"],str(zipped)],env,45)
                get_s+=time.monotonic()-t
                t=time.monotonic()
                extract(zipped,g,work)
                zipped.unlink()
                unpack_s+=time.monotonic()-t
            tsv=work/"inputs.tsv"
            tsv.write_text("".join(f'{m["id"]}\t{work/(m["id"]+".root")}\n' for m in members))
            require(sha(projector)==PROJECTOR,"Projector changed before execution")
            cmd=["/usr/bin/taskset","-c","27",projector,"--input-list",tsv,index/"labels.txt",index/"schema.json",
                 "1","2,1,1,*,3",w/"joint.root"]
            t=time.monotonic()
            with (w/"worker.log").open("x") as log:
                subprocess.run(cmd,env={**env,"RDF_VJET_EVENT_WITNESS":str(w/"events.txt"),"HOME":str(work),
                    "TMPDIR":str(work)},cwd=work,check=True,timeout=75,stdout=log,stderr=subprocess.STDOUT)
            project_s=time.monotonic()-t
            total_s=time.monotonic()-total_start
            ru=resource.getrusage(resource.RUSAGE_CHILDREN)
            cpu_s=(time.process_time()-cpu_start)+(ru.ru_utime-r0.ru_utime)+(ru.ru_stime-r0.ru_stime)
            require(shapes(base,w/"joint.root")==expected and all(
                sha(w/f"events.txt.{i}")==rec["sha256"] for i,rec in enumerate(by_part)),"Grouped physics differs")
            validated_s=time.monotonic()-total_start
            log=(w/"worker.log").read_text()
            summary=json.loads(next(line.split("=",1)[1] for line in log.splitlines() if line.startswith("projection_metrics=")))
            require(summary["entries"]==1715 and summary["rows"]==448 and summary["files"]==10 and summary["cells"]==21072,
                    "Incomplete grouped projection")
            trial=dict(files_per_group=size,remote_groups=len(labels),transfer_bytes=sum(staged[x]["bytes"] for x in labels),
                       download_s=get_s,verify_extract_s=unpack_s,projection_worker_s=project_s,
                       total_through_output_s=total_s,including_physics_verification_s=validated_s,cpu_s=cpu_s,
                       native=summary,physics="EXACT",witnesses=10,output_sha256=sha(w/"joint.root"))
            report["trials"].append(trial)
            save(out/"experiment.json",report)
            print("GROUP_LAYOUT_EXACT",len(labels),"remote_groups",round(total_s,3),"s including transfer/extraction",flush=True)
    for obj in report["placement"].values():
        require(stat(obj["lfn"],env)==obj["stat"],"EOS group changed after qualification")
    report["status"]="SERIAL_GROUPED_EOS_VERIFIED"
    save(out/"experiment.json",report)
    print(report["status"],flush=True)


def replacement_probe(base):
    """Use an independently published recapture to measure physical invalidation locally."""
    members, local=source(base)
    out=base/"grouped-eos"
    report=read(out/"experiment.json")
    old=read(out/"manifest.json")
    require(report["status"]=="SERIAL_GROUPED_EOS_VERIFIED" and old["placement_input_id"]==
            canonical({k:v for k,v in old.items() if k!="placement_input_id"}),"Physical manifest changed")
    root=base/"recapture-qualification/one/index"
    new=read(root/"index.json")
    pin="7abef0c9b6682f52f89c616f37264a5e3beb8c9545e525aaf4bee9bc3fa46ec2"
    require(new["index_id"]==pin==canonical({k:v for k,v in new.items() if k!="index_id"}) and
            sha(root/"members.jsonl")==new["files"]["members.jsonl"],"Wrong recapture release")
    replacement=[json.loads(s) for s in (root/"members.jsonl").read_text().splitlines()]
    require([x["partition"][0] for x in replacement]==[x["id"] for x in members],"Partition identities changed")
    changed=[i for i,x in enumerate(replacement) if x["rows_sha256"]!=members[i]["sha256"]]
    require(changed==[3],"Expected the one-partition recapture")
    i=changed[0]
    source_path=base/replacement[i]["locator"]/"native/rows.root"
    require(source_path.resolve()==source_path and source_path.is_relative_to(base) and
            sha(source_path)==replacement[i]["rows_sha256"],"Replacement row bytes differ")
    local[members[i]["id"]]=source_path
    members[i]={**members[i],"sha256":sha(source_path),"bytes":source_path.stat().st_size}
    results={}
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        work=Path(tmp)
        for size in SIZES:
            sizes, retained=[],[]
            for offset,label in zip(range(0,len(members),size),old["layouts"][str(size)]):
                newgroup=work/(label+".zip")
                deterministic_pack(newgroup,members[offset:offset+size],local)
                changed_bytes=sha(newgroup)!=old["groups"][label]["sha256"]
                require(changed_bytes==(offset<=i<offset+size),"Unexpected physical invalidation")
                if changed_bytes:
                    sizes.append(newgroup.stat().st_size)
                    # Model a self-consistently rehashed outer ZIP with a stale logical member list.
                    stale={**old["groups"][label],"sha256":sha(newgroup),"bytes":newgroup.stat().st_size}
                    dest=work/(label+"-stale")
                    dest.mkdir()
                    try:
                        extract(newgroup,stale,dest)
                    except ValueError:
                        pass
                    else:
                        raise RuntimeError("Replaced member accepted under stale logical membership")
                else:
                    retained.append(label)
            results[str(size)]={"regenerated_groups":len(sizes),"new_group_bytes":sum(sizes),
                                "unchanged_groups":retained,"stale_member_list":"REJECTED"}
    small=members[i]["bytes"]
    result={"initial_index":PIN,"replacement_index":pin,"logical_partition":members[i]["id"],
            "replacement_member_bytes":small,"layouts":results,"network_requests":0}
    save(out/"replacement.json",result)
    print("PHYSICAL_REPLACEMENT_VERIFIED",json.dumps(result,sort_keys=True))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("corpus",type=Path)
    p.add_argument("--local-replacement",action="store_true")
    args=p.parse_args()
    require(socket.getfqdn()=="hepcms-rubin.umd.edu" and 27 in os.sched_getaffinity(0),"Unexpected host or CPU")
    if args.local_replacement:
        replacement_probe(args.corpus.resolve(strict=True))
    else:
        run(args.corpus.resolve(strict=True))
