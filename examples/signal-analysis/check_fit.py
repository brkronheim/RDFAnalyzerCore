"""Check either backend's fit on the fixed synthetic signal-region model."""
import argparse
import json
from math import isfinite, sqrt
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", nargs="+", type=Path, help="one or both backend summary JSON files")
    args = parser.parse_args()
    errors = []
    for path in args.results:
        result = json.loads(path.read_text())
        fit = result["fit"]
        if result["mode"] != "asimov" or result["status"] not in {"combine_complete", "rabbit_complete"}:
            raise ValueError(f"{path}: expected a completed Asimov fit")
        estimate = fit["poi_results"]["r"]
        value, error = estimate["value"], estimate["error"]
        # For S=(20,10,5) and S+B=(40,20,15), the statistics-only
        # information is sum(S_i^2/(S_i+B_i)) = 50/3.
        counting_error = sqrt(3 / 50)
        if not isfinite(value) or abs(value - 1) > 1e-3:
            raise ValueError(f"{path}: signal strength {value} differs from the injected 1")
        if not isfinite(error) or not counting_error < error < 0.6:
            raise ValueError(f"{path}: unexpected profiled uncertainty {error}")
        if result["backend"] == "rabbit":
            if not fit["minimizer_status"]["success"] or abs(fit["edm"]) > 1e-6:
                raise ValueError(f"{path}: unsuccessful minimization")
            shapes = json.loads(Path(fit["histograms"]).read_text())["channels"]["sr"]
            for key in ("data", "prefit", "postfit"):
                if any(abs(a - b) > 0.01 for a, b in zip(shapes[key], (40, 20, 15), strict=True)):
                    raise ValueError(f"{path}: unexpected {key} counts {shapes[key]}")
        print(f"{result['backend']}: r={value:.6f}, profiled error={error:.6f}")
        errors.append(error)
    if max(errors) / min(errors) > 1.10:
        raise ValueError("Backend profiled errors differ by more than 10% for the tutorial model")


if __name__ == "__main__":
    main()
