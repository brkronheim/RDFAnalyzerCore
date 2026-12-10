"""Exercise two independent CorrectionSet implementations in a shared ELF namespace."""
import importlib
import importlib.util
import os
from pathlib import Path
import sys
import tempfile


def main(first):
    if importlib.util.find_spec("correctionlib") is None:
        return 77
    # Reproduce load order even when PyROOT hasn't made modules global yet.
    flags = sys.getdlopenflags()
    try:
        sys.setdlopenflags(os.RTLD_NOW | os.RTLD_GLOBAL)
        importlib.import_module(first)
        import correctionlib
        import rdfanalyzer
    finally:
        sys.setdlopenflags(flags)

    import numpy as np
    import uproot
    from test_python_correction_batch import configured

    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        source = root / "input.root"
        with uproot.recreate(source) as output:
            output.mktree("Events", {"pt": np.array([4.0])})
        analysis = configured(root, source, "native", ["pt", "offset"], systematics=False)
        analysis.define_nominal("offset", "1.")
        analysis.native.applyCorrection("corr", "sf", ["nominal"], [], "weight")
        analysis.histogram("weighted", "pt", 1, 0, 10, weight="weight")
        analysis.run()
        assert sum(analysis.histograms["weighted"]["sumw"]) == 5.0
        wheel = correctionlib.CorrectionSet.from_file(str(root / "corrections.json"))
        assert wheel["sf"].evaluate("nominal", 4.0, 1.0) == 5.0
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
