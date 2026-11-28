"""Interleave original and candidate W50 parser calls on the same saved cards."""
import argparse
import importlib.util
import json
from pathlib import Path
import time


def load_parser(tag, model):
    spec = importlib.util.spec_from_file_location(tag, model / "card_oracle.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.parse_card


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("cards", nargs="+", type=Path)
    parser.add_argument("--repeat", type=int, default=7)
    options = parser.parse_args()
    original = load_parser("original", options.baseline)
    candidate = load_parser("candidate", options.candidate)
    for card in options.cards:
        expected = original(card)
        assert candidate(card) == expected
        elapsed = {"before": [], "after": []}
        order = [("before", original), ("after", candidate)]
        for index in range(options.repeat):
            for tag, parse in order[::(-1 if index % 2 else 1)]:
                wall, cpu = time.perf_counter(), time.process_time()
                output = parse(card)
                elapsed[tag].append(dict(wall_s=time.perf_counter()-wall, cpu_s=time.process_time()-cpu))
                assert output == expected
        print(json.dumps(dict(card=str(card), paired=elapsed)), flush=True)
