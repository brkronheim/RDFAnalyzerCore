"""Persistence identity uses actual upstream references, policies and sealed bytes."""
from copy import deepcopy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from rdfplan_boundary import artifact_receipt, fingerprint, identity, resolve, verify_artifact, verify_evidence_files


def record(kind, ident, name="", branch="b0", ins=(), **fields):
    return dict(kind=kind,id=ident,name=name,branch_id=branch,
                inputs=[s for s,i in ins],input_ids=[i for s,i in ins],**fields)


def fixture():
    r=[record("branch","b0",detail="root"),record("source","s","jets"),
       record("define","m","calib",ins=[("jets","s")]),
       dict(kind="applied",name="calib",role="cms.jec",producer_id="m",branch_id="b0",
            attributes={"payload_md5":"0"*32,"payload_path":"/mutable/v1"}),
       record("filter","f","jet acceptance","b1",[("calib","m")]),
       record("branch","b1",branch="b1",parent_branch_id="b0",filter_id="f",detail="filter"),
       record("define","t","top","b1",[("calib","m"),("jets","s")],
              attributes={"model.resource.sha256":"d"*64,"model.expected_feature.0":"calib",
                          "model.expected_feature.1":"jets"}),
       record("define","w","weight","b1"),
       record("action","a","snapshot","b1",[("top","t"),("weight","w")]),
       dict(kind="lane",id="l",label="Nominal",action_id="a",branch_id="b1",attributes={"index":"0"},
            roles={"fit":"t","weight":"w"},paths={"fit":[0],"weight":[1]}),
       record("define","q","downstream","b1",[("top","t")]),
       dict(kind="opaque",name="cms undissected native",branch_id="b0")]
    p=dict(schema="rdf-observational-plan-v3",mode="full",status="completed",
           records=r,context={"era":"2022","sample":"DY"})
    e=dict(schema="rdf-boundary-evidence-v1",inputs=[dict(sha256="a"*64,entries=20,tree="Events",ranges=[[0,20]])],
           columns=[dict(name="top",type="double"),dict(name="weight",type="double")],
           components={"build":"b"*64},resources={"model":"d"*64,"JEC":{"sha256":"c"*64,"md5":"0"*32}},
           settings={"cut":30},coverage={"status":"complete","partition_manifest_sha256":"e"*64},
           opaque={"policy":"sealed-upstream-capsule","sha256":"f"*64})
    return p,e


def key(p,e):
    return resolve(p,"snapshot",e)["dependency_sha256"]


class BoundaryTests(unittest.TestCase):
    def test_upstream_changes_invalidate(self):
        p,e=fixture()
        baseline=key(p,e)
        for path,val in [
            (["inputs",0,"sha256"],"1"*64),(["inputs",0,"ranges"],[[1,20]]),
            (["components","build"],"1"*64),(["resources","JEC","sha256"],"1"*64),
            (["settings","cut"],25),(["coverage","partition_manifest_sha256"],"1"*64),
            (["columns",0,"type"],"float"),(["opaque","sha256"],"1"*64)]:
            with self.subTest(path=path):
                changed=deepcopy(e)
                obj=changed
                for part in path[:-1]:
                    obj=obj[part]
                obj[path[-1]]=val
                self.assertNotEqual(key(p,changed),baseline)
        for idx,field,value in [(6,"attributes",{"model.expected_feature.0":"jets","model.expected_feature.1":"calib",
                                                   "model.resource.sha256":"d"*64}),
                                (9,"label","JERUp"),(6,"input_ids",["s","m"])]:
            changed=deepcopy(p)
            changed["records"][idx][field]=value
            self.assertNotEqual(key(changed,e),baseline)
        changed=deepcopy(p);changed["context"]["era"]="2023"
        self.assertNotEqual(key(changed,e),baseline)
        changed=deepcopy(p);changed["records"][3]["attributes"]["payload_path"]="/immutable/new-location"
        self.assertEqual(key(changed,e),baseline)

    def test_stable_across_plan_ids_and_excludes_consumers(self):
        p,e=fixture()
        baseline=key(p,e)
        p["slots"]=4
        p["provenance"]={"downstream.pdf_prescription":"paired"}
        p["records"][8]["attributes"]={"output.bin_edges":"1 2 3"}
        p["records"][10]["attributes"]={"style":"red"}
        self.assertEqual(key(p,e),baseline)
        rename={r["id"]:"other_"+r["id"] for r in p["records"] if r.get("id")}
        for r in p["records"]:
            for k in ("id","branch_id","parent_branch_id","filter_id","action_id","producer_id"):
                if k in r:
                    r[k]=rename[r[k]]
            if "input_ids" in r:
                r["input_ids"]=[rename[i] for i in r["input_ids"]]
            if "roles" in r:
                r["roles"]={k:rename[i] for k,i in r["roles"].items()}
        self.assertEqual(key(p,e),baseline)

    def test_distinct_identical_looking_bookings_and_downstream_registry(self):
        p,e=fixture()
        twin=deepcopy(p["records"][6]); twin["id"]="twin"
        p["records"].insert(7,twin)
        baseline=key(p,e)
        act=next(r for r in p["records"] if r["kind"]=="action")
        lane=next(r for r in p["records"] if r["kind"]=="lane")
        act["input_ids"][0]=lane["roles"]["fit"]="twin"
        self.assertNotEqual(key(p,e),baseline)
        baseline=key(p,e)
        p["records"].append(dict(kind="mapping",branch_id="b1",producer_id="twin",label="Nominal",
                                 logical="unrelated_downstream_registry_entry",name="top"))
        self.assertEqual(key(p,e),baseline)

    def test_fail_closed_and_capsule_evidence(self):
        p,e=fixture()
        for mod in ["opaque","resource","coverage","incomplete","wrong_lane","missing_branch","partial"]:
            with self.subTest(mod=mod),self.assertRaises((KeyError,ValueError)):
                a,b=deepcopy(p),deepcopy(e)
                if mod=="opaque": b["opaque"]=None
                if mod=="resource": del b["resources"]["JEC"]
                if mod=="coverage": b["coverage"]["status"]="unknown"
                if mod=="partial": b["coverage"]["status"]="approved_partial"
                if mod=="incomplete": a["mode"]="summary"
                if mod=="wrong_lane": a["records"][9]["roles"]["weight"]="t"
                if mod=="missing_branch": a["records"][5].pop("filter_id")
                key(a,b)

    def test_evidence_byte_verification_and_migration(self):
        with TemporaryDirectory() as d:
            path=Path(d)/"sealed";path.write_bytes(b"upstream")
            h=fingerprint(path,md5=True)
            _,e=fixture()
            e["inputs"][0]["sha256"]=h["sha256"]
            e["components"]={"native":h["sha256"]}
            e["resources"]={"JEC":h}
            e["opaque"]["sha256"]=h["sha256"]
            files=dict(inputs=[path],components={"native":path},resources={"JEC":path},capsule=path)
            verify_evidence_files(e,**files)
            alias=Path(d)/"other";alias.write_bytes(b"upstream")
            files["resources"]["JEC"]=alias
            verify_evidence_files(e,**files)
            alias.write_bytes(b"updated")
            with self.assertRaisesRegex(ValueError,"resources bytes for JEC"):
                verify_evidence_files(e,**files)

    def test_receipt_checks_every_byte_and_requested_identity(self):
        with TemporaryDirectory() as d:
            a=Path(d)/"boundary";a.write_bytes(b"fit")
            k=key(*fixture());ref=artifact_receipt(a,k)
            self.assertEqual(verify_artifact(a,ref,k),ref)
            with self.assertRaises(ValueError):
                verify_artifact(a,ref,identity("different range"))
            a.write_bytes(b"bit")
            with self.assertRaises(ValueError):
                verify_artifact(a,ref,k)


if __name__=="__main__":
    unittest.main()
