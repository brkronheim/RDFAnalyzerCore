"""Prepared-input authority, mutation rejection and zero-rehash leases."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import campaign_closure as cc
from rdfproduction.interval_plan import prepare_interval_store
from rdfproduction.partition_store import partition_id
from rdfproduction.prepared_input import (campaign_input,ledger_input,open_prepared,operator_input,
                                          create_range_lease, ledger_inputs, local_mount_origin, open_range_lease,
                                          prepare_input, prepare_source, source_identity,
                                          verify_scope, verify_source)
from run_bundle import content_digest,write_json


class PreparedInputTest(unittest.TestCase):
    def setUp(self):
        temp=TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.src=self.root/"source.root"
        self.src.write_bytes(b"fake fixture for content and lease checks")
        self.sha=hashlib.sha256(self.src.read_bytes()).hexdigest()
        self.scope=operator_input(self.sha,"DY","preEE","Events",20,self.src.stat().st_size,[[2,11]],"a"*64)
        self.stage=self.root/"stage"

    def prepare(self):
        return prepare_input(self.src,self.stage,self.scope,tree_entries=lambda path,tree:20)

    def test_prepared_leases_never_reopen_replica_or_hash_staged_bytes(self):
        pin=self.prepare()
        self.src.unlink()
        # Data consumption is by the child via the held file description.
        # SHA-256 without initial data is used for streaming whole-file hashes.
        original=hashlib.sha256
        def no_stream(*args,**kwargs):
            self.assertTrue(args,"A prepared lease attempted streaming hash of the file")
            return original(*args,**kwargs)
        with patch("rdfproduction.prepared_input.hashlib.sha256",side_effect=no_stream):
            for _ in range(2):
                with open_prepared(self.stage,pin,self.scope) as held:
                    out=subprocess.check_output([sys.executable,"-c",
                        "import pathlib,sys;sys.stdout.buffer.write(pathlib.Path(sys.argv[1]).read_bytes())",held.fd_path],
                        pass_fds=(held.fd,))
                    self.assertEqual(original(out).hexdigest(),self.sha)
                    self.assertEqual(held.record["source_hash_passes"],1)

    def test_wrong_input_or_tree_never_published(self):
        self.src.write_bytes(b"?"*self.scope["bytes"])
        with self.assertRaisesRegex(ValueError,"Source bytes"):
            self.prepare()
        self.assertFalse(self.stage.exists())
        altered=dict(self.scope,input=dict(self.scope["input"],sha256=hashlib.sha256(self.src.read_bytes()).hexdigest()))
        with self.assertRaisesRegex(ValueError,"entry count"):
            prepare_input(self.src,self.stage,altered,tree_entries=lambda path,tree:19)
        self.assertFalse(self.stage.exists())

    def test_substitutions_and_adjacent_claims_are_rejected(self):
        pin=self.prepare()
        for field,val in (("ranges",[[1,11]]),("tree","Runs"),("sha256","b"*64)):
            changed=dict(self.scope,input=dict(self.scope["input"],**{field:val}))
            with self.subTest(field=field),self.assertRaisesRegex(ValueError,"different scientific"):
                with open_prepared(self.stage,pin,changed): pass
        path=self.stage/"attestation.json"
        record=json.loads(path.read_text())
        record["file"]["size"]+=1
        write_json(path,record)
        with self.assertRaisesRegex(ValueError,"controller pin"):
            with open_prepared(self.stage,pin,self.scope): pass

    def test_same_bytes_new_inode_and_hardlinks_fail(self):
        pin=self.prepare()
        file=self.stage/"input.root"
        os.link(file,self.root/"alias")
        with self.assertRaisesRegex(ValueError,"hardlink"):
            with open_prepared(self.stage,pin,self.scope): pass
        (self.root/"alias").unlink()
        file.rename(self.stage/"backup")
        file.write_bytes(self.src.read_bytes())
        file.chmod(0o400)
        with self.assertRaisesRegex(ValueError,"inode"):
            with open_prepared(self.stage,pin,self.scope): pass

    def test_store_change_during_lease_detected_even_after_mtime_restored(self):
        pin=self.prepare()
        link=self.root/"stage_alias"
        link.symlink_to(self.stage)
        with self.assertRaisesRegex(ValueError,"symbolic"):
            with open_prepared(link,pin,self.scope): pass
        with self.assertRaisesRegex(ValueError,"timestamps"):
            with open_prepared(self.stage,pin,self.scope) as held:
                st=held.path.stat()
                held.path.chmod(0o600)
                held.path.write_bytes(b"X"*st.st_size)
                held.path.chmod(0o400)
                os.utime(held.path,ns=(st.st_atime_ns,st.st_mtime_ns))

    def test_fallback_holds_private_bytes_while_source_changes(self):
        with verify_source(self.src,self.scope,tree_entries=lambda p,k:20,local_dir=self.root) as held:
            self.src.write_bytes(b"X"*self.scope["bytes"])
            self.assertEqual(hashlib.sha256(Path(held.fd_path).read_bytes()).hexdigest(),self.sha)
        self.assertFalse(held.path.exists())

    def test_sealed_interval_ledger_never_trusts_adjacent_digest(self):
        lines=self.root/"intervals.jsonl"
        rows=[dict(sample="DY",tree="Events",file_sha256=self.sha,start=a,stop=b) for a,b in [[0,8],[8,17]]]
        lines.write_text("".join(json.dumps(r)+"\n" for r in rows))
        db=self.root/"stats.sqlite"
        prepare_interval_store(lines,db,"run",hashlib.sha256(lines.read_bytes()).hexdigest(),
                               window=3,batch=2,max_attempts=1)
        with closing(sqlite3.connect(db)) as conn:
            plan=conn.execute("SELECT value FROM meta WHERE key='plan_digest'").fetchone()[0]
        pid=partition_id("run","DY",self.sha+"#Events",0,8)
        scope=ledger_input(db,plan,pid,era="preEE",entries=20,size=self.scope["bytes"])
        self.assertEqual(scope["input"]["ranges"],[[0,8]])
        with closing(sqlite3.connect(db)) as conn:
            conn.execute("UPDATE partitions SET stop=7 WHERE partition_id=?",(pid,))
            conn.commit()
        with self.assertRaisesRegex(ValueError,"sealed plan"):
            ledger_input(db,plan,pid,era="preEE",entries=20,size=self.scope["bytes"])

    def test_one_source_many_ranges_with_independent_live_pins(self):
        lines = self.root / "ranges.jsonl"
        rows = [dict(sample="DY", tree="Events", file_sha256=self.sha, start=i, stop=i + 5)
                for i in (0, 5, 10, 15)]
        lines.write_text("".join(json.dumps(row) + "\n" for row in rows))
        db = self.root / "roots.sqlite"
        plan = prepare_interval_store(lines, db, "run", hashlib.sha256(lines.read_bytes()).hexdigest(), window=4, batch=4, max_attempts=2)["plan_digest"]
        scopes = list(ledger_inputs(db, plan, {self.sha + "#Events": {
            "era": "preEE", "entries": 20, "size": self.scope["bytes"],
        }}))
        self.assertEqual(len({content_digest(source_identity(scope)) for scope in scopes}), 1)
        with patch("rdfproduction.prepared_input._tree_entries", return_value=20) as tree:
            source_pin = prepare_source(self.src, self.stage, scopes[0])
        tree.assert_called_once()
        self.src.unlink()
        original_hash = hashlib.sha256

        def no_stream(*args, **kwargs):
            self.assertTrue(args, "A range lease attempted streaming source verification")
            return original_hash(*args, **kwargs)

        with patch("rdfproduction.prepared_input.hashlib.sha256", side_effect=no_stream):
            leases = [create_range_lease(self.stage, source_pin, scope) for scope in scopes]
            self.assertEqual(len({content_digest(lease) for lease in leases}), 4)
            self.assertEqual({lease["source_attestation_id"] for lease in leases}, {source_pin})
            revised = dict(scopes[0], authority=dict(scopes[0]["authority"], id="a" * 64))
            self.assertEqual(create_range_lease(self.stage, source_pin, revised), leases[0])
            with open_range_lease(self.stage, leases[0], content_digest(leases[0]), revised):
                pass
            for scope, lease in zip(scopes, leases, strict=True):
                with open_range_lease(self.stage, lease, content_digest(lease), scope) as held:
                    self.assertEqual(held.source_record["source_hash_passes"], 1)
            with self.assertRaisesRegex(ValueError, "does not bind"):
                with open_range_lease(self.stage, leases[0], content_digest(leases[0]), scopes[1]):
                    pass
        staged = self.stage / "input.root"
        staged.chmod(0o600)
        staged.write_bytes(b"!" * self.scope["bytes"])
        staged.chmod(0o400)
        for scope, lease in zip(scopes, leases, strict=True):
            with self.assertRaisesRegex(ValueError, "timestamps"):
                with open_range_lease(self.stage, lease, content_digest(lease), scope):
                    pass

    def test_mount_namespace_reuse_requires_exact_pinned_disk_origin(self):
        campaign = "run"
        partition = partition_id(campaign, "DY", self.sha + "#Events", 2, 11)
        scope = dict(self.scope, authority={"kind": "sealed-partition-plan", "id": "a" * 64,
                                            "campaign": campaign, "partition": partition})
        origin = {"filesystem": "ext4", "mount_id": "106", "boot_id": "local-boot",
                  "major_minor": "253:3", "root": "/", "mount_point": "/data",
                  "mount_source": "/dev/mapper/local-data"}
        module = "rdfproduction.prepared_input._local_mount"
        with patch(module, return_value=origin):
            pin = prepare_source(self.src, self.stage, scope, tree_entries=lambda path, tree: 20)
            lease = create_range_lease(self.stage, pin, scope)
            self.assertEqual(local_mount_origin(self.stage / "input.root"), origin)
        lease_id = content_digest(lease)
        origins = {origin["mount_id"]: origin}
        clone = dict(origin, mount_id="1278")
        with patch(module, return_value=clone):
            with self.assertRaisesRegex(ValueError, "filesystem or boot changed"):
                with open_range_lease(self.stage, lease, lease_id, scope):
                    pass
            with open_range_lease(self.stage, lease, lease_id, scope, mount_origins=origins) as held:
                self.assertEqual(content_digest(held.source_record), pin)
                self.assertEqual(held.record, lease)
        for field, value in (("filesystem", "tmpfs"), ("boot_id", "other"), ("major_minor", "253:4"),
                             ("root", "/alias"), ("mount_point", "/other"), ("mount_source", "/dev/other")):
            with self.subTest(field=field), patch(module, return_value=dict(clone, **{field: value})):
                with self.assertRaisesRegex(ValueError, "filesystem or boot changed"):
                    with open_range_lease(self.stage, lease, lease_id, scope, mount_origins=origins):
                        pass
        path = self.stage / "input.root"
        path.rename(self.stage / "old.root")
        path.write_bytes(self.src.read_bytes())
        path.chmod(0o400)
        with patch(module, return_value=clone), self.assertRaisesRegex(ValueError, "inode"):
            with open_range_lease(self.stage, lease, lease_id, scope, mount_origins=origins):
                pass

    def test_campaign_scope_is_bound_to_external_id_and_half_open_authorized_ranges(self):
        stage=self.root/"campaign-input"
        stage.mkdir()
        (stage/"input.root").write_bytes(self.src.read_bytes())
        desc=dict(name="DY",boundary="two fragments",external_requirements=[],restore_driver="driver",
                  evidence={s:["input.root"] for s in cc.SECTIONS},
                  dataset=dict(sample="DY",era="preEE",files=[dict(path="input.root",sha256=self.sha,
                               bytes=self.scope["bytes"],tree="Events",events=20)],partitions=[
                               dict(file="input.root",first=a,last=b) for a,b in [[0,4],[5,8],[8,13]]]))
        (stage/"driver").write_text("pass\n")
        campaign=self.root/"release"
        pin=cc.seal(stage,desc,campaign)["campaign_id"]
        with self.assertRaisesRegex(ValueError,"independently accepted"):
            campaign_input(campaign,"f"*64,"input.root")
        with self.assertRaisesRegex(ValueError,"outside"):
            campaign_input(campaign,pin,"input.root",ranges=[[2,8]])
        scope=campaign_input(campaign,pin,"input.root",ranges=[[6,11]])
        scope_path=self.root/"scope.json"
        write_json(scope_path,scope)
        self.assertEqual(verify_scope(scope_path,content_digest(scope)),scope)
        write_json(scope_path,dict(scope,sample="other"))
        with self.assertRaisesRegex(ValueError,"accepted scope"):
            verify_scope(scope_path,content_digest(scope))


if __name__=="__main__":
    unittest.main()
