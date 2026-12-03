import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from rdfproduction.interval_plan import prepare_interval_store
from rdfproduction.partition_store import PartitionStore


class PreparedIntervalImport(unittest.TestCase):
    def test_bad_stream_never_publishes_partial_state(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            spec=dict(sample="DY",file_sha256="0"*64,tree="Events",start=0,stop=10)
            path=root/"intervals.jsonl"
            db=root/"state.sqlite"
            def submit(rows, expected=None):
                data=b"".join((json.dumps(r)+"\n").encode() for r in rows)
                path.write_bytes(data)
                return prepare_interval_store(path,db,"pinned",expected or hashlib.sha256(data).hexdigest(),
                                              window=3,batch=2,max_attempts=2)
            for rows,expected in (([spec],"f"*64),([spec,spec],None),([spec,dict(spec,start=9,stop=11)],None)):
                with self.assertRaises(ValueError):
                    submit(rows,expected)
                self.assertFalse(db.exists())
            self.assertEqual(submit([spec,dict(spec,start=10,stop=13)])["root_count"],2)
            with self.assertRaises(FileExistsError):
                submit([spec])
            store=PartitionStore(db)
            try:
                self.assertEqual(store.summary()["root_count"],2)
                self.assertFalse(store.active())
            finally:
                store.close()
