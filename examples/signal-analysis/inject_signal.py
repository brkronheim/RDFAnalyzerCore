"""Make fixed synthetic observations from already validated tutorial cards."""
import argparse
import json
from pathlib import Path

import numpy as np
import uproot

from statistical_inference.model import read_model


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="directory containing tutorial SR and CR cards")
    parser.add_argument("destination", type=Path, help="new directory for cards and observations")
    parser.add_argument("--strength", type=float, default=1.6)
    parser.add_argument("--level", choices=("poisson", "rate", "weight", "shape", "full"),
                        default="full")
    args = parser.parse_args()
    if not np.isfinite(args.strength) or args.strength < 0:
        parser.error("strength must be finite and nonnegative")
    regions = ("sr", "cr")
    cards = [args.source / f"datacard_{region}.txt" for region in regions]
    model = read_model(cards, template_reader="uproot")
    if [channel["name"] for channel in model["channels"]] != list(regions):
        parser.error("expected the two tutorial channels sr and cr")
    args.destination.mkdir()
    reference = {"strength": args.strength, "level": args.level, "channels": {}}
    for card, channel in zip(cards, model["channels"], strict=True):
        name = channel["name"]
        signal = np.zeros(len(channel["data"]["values"]))
        background = np.zeros_like(signal)
        for process in channel["processes"]:
            yields = signal if process["signal"] else background
            yields += process["values"]
        observation = background + args.strength * signal
        edges = channel["data"]["edges"]
        sidecar = args.source / f"shapes_{name}.root"
        # Create exactly one data_obs key. Appending a second cycle can
        # lead different ROOT readers to select different observations.
        with uproot.open(sidecar) as original, uproot.recreate(args.destination / sidecar.name) as root:
            for key, histogram in original.items(cycle=False):
                if key != "data_obs":
                    root[key] = histogram
            root["data_obs"] = observation, np.asarray(edges)
        selected = []
        for line in card.read_text().splitlines():
            tokens = line.split()
            if len(tokens) >= 2:
                nuisance, kind = tokens[:2]
                if kind == "autoMCStats" and args.level != "full":
                    continue
                if kind in {"lnN", "shape"} and args.level == "poisson":
                    continue
                if kind == "shape" and args.level == "rate":
                    continue
                if kind == "shape" and args.level == "weight" and nuisance not in {"efficiency", "pileup"}:
                    continue
            selected.append(line)
        (args.destination / card.name).write_text("\n".join(selected) + "\n")
        reference["channels"][name] = {"edges": edges, "signal": signal.tolist(),
            "background": background.tolist(), "observation": observation.tolist()}
    (args.destination / "injection.json").write_text(json.dumps(reference, indent=2) + "\n")
    print(f"Wrote the {args.level} model with synthetic r={args.strength:g} to {args.destination}")


if __name__ == "__main__":
    main()
