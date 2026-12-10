"""Prepare the tutorial cards and print a validated model and Asimov expectations."""
import argparse
import json
from pathlib import Path

from create_datacards import DatacardGenerator
from statistical_inference.model import read_model


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("configuration", type=Path, nargs="?", default=Path("model.yaml"))
    args = parser.parse_args()
    generator = DatacardGenerator(args.configuration, strict_inputs=True)
    generator.run()
    cards = [Path(generator.output_dir) / f"datacard_{region}.txt"
             for region in generator.control_regions]
    model = read_model(cards, template_reader="uproot")
    summary = {}
    for channel in model["channels"]:
        name = channel["name"]
        processes = {p["name"]: p for p in channel["processes"]}
        expected_processes = set(generator.control_regions[name]["processes"])
        if processes.keys() != expected_processes:
            raise ValueError(f"{name} process coverage differs from model.yaml")
        data = channel["data"]
        prediction = [sum(values) for values in zip(*(p["values"] for p in processes.values()))]
        if any(value <= 0 for value in prediction):
            raise ValueError(f"{name} has bins with nonpositive total expectation")
        summary[name] = {
            "edges": data["edges"], "expected_at_r1": prediction,
            "processes": processes,
            "effects": [effect for effect in model["effects"] if effect["channel"] == name],
            "auto_mc_stats": model["mc_stat"],
        }
    output = Path(generator.output_dir) / "template_summary.json"
    output.write_text(json.dumps(summary, indent=2, allow_nan=False) + "\n")
    print(f"Validated {', '.join(summary)}. Inspect {output} before fitting.")


if __name__ == "__main__":
    main()
