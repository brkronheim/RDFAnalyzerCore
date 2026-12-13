"""Estimate how a shared shape nuisance contributes local rate and shape information."""
import argparse
import json
from pathlib import Path

import numpy as np


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=Path)
    parser.add_argument("--nuisance", default="pileup")
    parser.add_argument("--strength", type=float, default=1.6)
    parser.add_argument("--background-lnN", type=float, default=1.1)
    args = parser.parse_args()
    signal, background, combined, rate = [], [], [], []
    for channel, record in json.loads(args.summary.read_text()).items():
        processes = record["processes"]
        if sorted(processes) != ["background", "signal"]:
            raise ValueError("Expected the tutorial's signal and background processes")
        shifts, rates = [], []
        for name, strength in (("signal", args.strength), ("background", 1.)):
            nominal = np.array(processes[name]["values"])
            if nominal.sum() <= 0.:
                raise ValueError(f"Nonpositive total {channel}/{name}")
            effect, = [item for item in record["effects"]
                       if item["name"] == args.nuisance and item["process"] == name]
            up, down = (np.array(effect[direction]["values"]) for direction in ("up", "down"))
            ratios = [v.sum() / nominal.sum() for v in (up, down)]
            print(f"{channel}/{name} up/nominal {ratios[0]:.4f} down/nominal {ratios[1]:.4f}")
            shifts.append(strength * (up - down) / 2)
            rates.append(strength * nominal * (ratios[0] - ratios[1]) / 2)
            (signal if name == "signal" else background).extend(nominal)
        combined.extend(shifts[0] + shifts[1])
        rate.extend(rates[0] + rates[1])

    signal, background, combined, rate = map(np.asarray, (signal, background, combined, rate))
    expectation = args.strength * signal + background
    if np.any(expectation <= 0.):
        raise ValueError("The local information estimate requires positive nominal predictions")
    norm = np.log(args.background_lnN) * background
    for model, nuisance_derivatives in (
        ("Fixed", []),
        ("Background normalization", [norm]),
        ("Plus full shape nuisance", [norm, combined]),
        ("Plus rate component only", [norm, rate]),
        ("Plus residual shape component only", [norm, combined - rate]),
    ):
        jacobian = np.array([signal, *nuisance_derivatives]).T
        info = (jacobian.T / expectation) @ jacobian
        info[1:, 1:] += np.eye(len(nuisance_derivatives))
        covariance = np.linalg.inv(info)
        error = np.sqrt(covariance[0, 0])
        correlation = (covariance[0, 2] / (error * np.sqrt(covariance[2, 2]))
                       if len(nuisance_derivatives) == 2 else np.nan)
        print(f"{model:38s} sigma(r) {error:.4f}  corr(r, nuisance) {correlation:.3f}")


if __name__ == "__main__":
    main()
