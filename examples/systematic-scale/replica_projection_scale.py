"""Measure lookup and projection for one synthetic packed replica family."""
import argparse
import json
from pathlib import Path
import sys
import time

import numpy as np
import ROOT


def run(model_code, labels_count, measured_repeats):
    sys.path.insert(0, str(model_code))
    from build_model import rows_from_bank

    labels = ["Nominal"] + [f"pdf{i}" for i in range(1, labels_count)]
    channels = {"zee": {"source_rows": [[i] for i in range(13)]},
                "zmumu": {"source_rows": [[i] for i in range(13, 26)]}}
    ROOT.gInterpreter.Declare("""
    #include <THnSparse.h>
    void fillSyntheticBank(TMemFile& file, int labels) {
        const int n[]{26, 12, labels};
        const double lo[]{0, 0, 0}, hi[]{26, 12, double(labels)};
        THnSparseD bank("vjet_joint_sumw", "", 3, n, lo, hi);
        bank.Sumw2();
        for (int l = 0; l < labels; ++l) {
            for (int row = 0; row < 26; ++row) {
                double coordinates[]{row + .5, 3.5, l + .5};
                bank.Fill(coordinates, -1);
                bank.Fill(coordinates, 2 + (row + l) % 19);
            }
        }
        file.WriteObject(&bank, bank.GetName());
    }
    """)
    bank = ROOT.TMemFile("synthetic-packed-replicas.root", "RECREATE")
    schema = dict(labels=labels, component_radices=[9, 6, 15, 11, 11, 3, 3],
                  component_offset=1, LHE3="central float(1.52) removed")
    bank.WriteObject(ROOT.TObjString(json.dumps(schema)), "__vjet_joint_schema_v1")
    ROOT.fillSyntheticBank(bank, labels_count)
    selected = labels[::-1] + ["absent"]
    rows_from_bank(bank, channels, selected, labels)
    wall, cpu = [], []
    for _ in range(measured_repeats):
        start, start_cpu = time.perf_counter(), time.process_time()
        result = rows_from_bank(bank, channels, selected, labels)
        wall.append(time.perf_counter() - start)
        cpu.append(time.process_time() - start_cpu)
    assert list(result) == selected[:-1]
    subset = rows_from_bank(bank, channels, selected[::2], labels)
    assert list(subset) == [name for name in selected[::2] if name != "absent"]
    for i, name in enumerate(labels):
        positive = 2 + (np.arange(26) + i) % 19
        expected = np.column_stack((positive - 1, positive ** 2 + 1))
        np.testing.assert_array_equal(result[name], expected)
        if name in subset:
            np.testing.assert_array_equal(subset[name], expected)
    print(json.dumps(dict(logical_labels=len(labels), physical_reco_states=None,
                          projected_pairs=len(labels) * 26, cpu_s=cpu, wall_s=wall)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model_code", type=Path)
    parser.add_argument("labels", type=int)
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()
    run(args.model_code, args.labels, args.repeat)
