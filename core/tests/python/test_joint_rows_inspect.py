"""Check the accepted-index inspection path with two native TTree shards."""
from array import array

import pytest

from rdfproduction import joint_rows_shard_plan as planning
from rdfproduction import joint_rows_whole as whole
from rdfproduction import joint_rows_whole_dataset as accepted
from rdfproduction.joint_rows_inspect import inspect_columns
from run_bundle import content_digest, file_digest, write_json


def write_tree(ROOT, path, events):
    output = ROOT.TFile.Open(str(path), "RECREATE")
    tree = ROOT.TTree("JointIterationRows", "JointIterationRows")
    values = {}
    for name, typename in whole.ROW_TYPES.items():
        if typename == "RVec<double>":
            values[name] = ROOT.VecOps.RVec("double")()
            tree.Branch(name, values[name])
        else:
            storage, leaf = ("Q", "l") if typename == "uint64_t" else ("I", "i")
            values[name] = array(storage, [0])
            tree.Branch(name, values[name], f"{name}/{leaf}")
    for i, event in enumerate(events):
        values["event"][0] = event
        values["run"][0] = 43
        values["rdfvjet_source_entry"][0] = i
        fills = values["joint_hist_fills"]
        fills.clear()
        for value in ([1.0, 7.0, 2.0, -8.5] if i == 0 else [2.0, 4.0, 3.0, 6.0, 3.0, 1.0, 4.0, 1.5]):
            fills.push_back(value)
        tree.Fill()
    tree.Write()
    output.Close()


@pytest.fixture
def publication(tmp_path, monkeypatch):
    pytest.importorskip("uproot")
    ROOT = pytest.importorskip("ROOT")
    files = [{"sha256": digit * 64, "tree": "Events", "entries": 2, "bytes": 100, "era": "2022"}
             for digit in ("1", "2")]
    campaign, sample = "test-campaign", "test-sample"
    scopes = [
        {"sample": sample, "era": "2022", "input": source | {"ranges": [[0, 2]]},
         "authority": {"campaign": campaign,
                       "partition": planning.partition_id(campaign, sample, f"{source['sha256']}#Events", 0, 2)}}
        for source in files
    ]
    monkeypatch.setattr(planning, "ledger_inputs", lambda *args: scopes)
    inventory = {"schema": planning.INVENTORY_SCHEMA, "files": files}
    plan = planning.plan(None, "0" * 64, inventory, planning.inventory_identity(inventory), {"max_files": 1})
    plan_path = tmp_path / "plan.json"
    write_json(plan_path, plan)

    products = tmp_path / "products"
    selections = []
    for i, shard in enumerate(plan["shards"]):
        locator = f"shard-{i}"
        product = products / locator
        for dir_name in ("native", "attestation"):
            (product / dir_name).mkdir(parents=True)
        rows = product / "native/rows.root"
        write_tree(ROOT, rows, [2**63 + 10 * i + j for j in range(2)])
        write_json(product / "attestation/schema.json", {"labels": ["Nominal", "jerUp"]})
        (product / "attestation/labels.txt").write_text("Nominal\njerUp\n")
        for name in whole.FILES - {"native/rows.root", "attestation/schema.json", "attestation/labels.txt"}:
            (product / name).write_text(f"test member {name}\n")
        manifest = {"schema": whole.SCHEMA, "rows": 2, "rows_size": rows.stat().st_size,
                    "upstream_id": "a" * 64, "dependency_sha256": "b" * 64, "science_id": "c" * 64,
                    "files": {name: file_digest(product / name) for name in whole.FILES}}
        manifest["product_id"] = content_digest(manifest)
        write_json(product / "product.json", manifest)
        selections.append({"shard_id": shard["shard_id"], "product_id": manifest["product_id"], "locator": locator})

    def fixture_generation(path, recipe, entry, planned):
        product = whole.verify_files(path, entry["product_id"])
        return product | {"artifact_schema": whole.SCHEMA, "rows_sha256": product["files"]["native/rows.root"]}

    # This synthetic capture has no worker graph. Publication still seals the
    # real files, and inspection uses every ordinary replay admission check.
    monkeypatch.setattr(accepted, "_generation", fixture_generation)
    selection = {"schema": "rdf-vjet-joint-generation-selection-v1", "plan_id": plan["plan_id"],
                 "upstream_id": "a" * 64, "products": selections}
    selection["selection_id"] = content_digest(selection)
    selection_path = tmp_path / "selection.json"
    write_json(selection_path, selection)
    index = tmp_path / "index"
    receipt = accepted.publish(plan_path, plan["plan_id"], selection_path, selection["selection_id"], products, index)
    return index, receipt["index_id"], products


def test_native_arrays_are_bounded_and_preserve_order(publication):
    ak = pytest.importorskip("awkward")
    scalar = inspect_columns(*publication, ["event", "run"], entry_start=1, max_rows=2)
    assert scalar.total_rows == 4
    assert scalar.labels == ("Nominal", "jerUp")
    assert scalar.coverage["status"] == "complete"
    assert list(scalar.columns) == ["event", "run"]
    assert scalar.columns["event"].tolist() == [2**63 + 1, 2**63 + 10]
    assert scalar.columns["event"].dtype.name == "uint64"
    assert scalar.columns["run"].dtype.name == "uint32"
    assert [(span.entry_start, span.entry_stop, span.result_offset) for span in scalar.spans] == [(1, 2, 0), (0, 1, 1)]

    packed = inspect_columns(*publication, ["joint_hist_fills"], entry_start=1, max_rows=2, library="ak")
    assert ak.to_list(packed.columns["joint_hist_fills"]) == [
        [2.0, 4.0, 3.0, 6.0, 3.0, 1.0, 4.0, 1.5],
        [1.0, 7.0, 2.0, -8.5],
    ]
    assert str(ak.type(packed.columns["joint_hist_fills"])) == "2 * var * float64"
    empty = inspect_columns(*publication, ["event", "joint_hist_fills"], entry_start=4, library="ak")
    assert empty.spans == ()
    assert str(ak.type(empty.columns["event"])) == "0 * uint64"
    assert str(ak.type(empty.columns["joint_hist_fills"])) == "0 * var * float64"


def test_inspection_checks_admission_and_touched_payload(publication):
    index, pin, products = publication
    with pytest.raises(ValueError, match="Wrong index_id"):
        inspect_columns(index, "f" * 64, products, ["event"])
    with pytest.raises(ValueError, match="Use library='ak'"):
        inspect_columns(*publication, ["joint_hist_fills"])
    with pytest.raises(ValueError, match="exceeds the accepted row count"):
        inspect_columns(*publication, ["event"], entry_start=5)
    with (products / "shard-1/native/rows.root").open("ab") as rows:
        rows.write(b"changed")
    assert len(inspect_columns(*publication, ["event"], max_rows=1).columns["event"]) == 1
    with pytest.raises(ValueError, match="member changed: native/rows.root"):
        inspect_columns(*publication, ["event"], entry_start=1, max_rows=2)
    (index / "labels.txt").write_text("jerUp\nNominal\n")
    with pytest.raises(ValueError, match="Changed dataset evidence"):
        inspect_columns(*publication, ["event"], max_rows=1)
