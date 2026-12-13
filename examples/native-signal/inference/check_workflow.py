"""Run the native inference tutorial from an isolated directory."""
import argparse
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=Path)
    parser.add_argument("plotter", type=Path)
    parser.add_argument("--threads", type=int, default=1)
    args = parser.parse_args()
    try:
        import ROOT  # noqa: F401
    except ImportError:
        print("PyROOT is required to generate and check the tutorial fixture.")
        return 77

    tutorial = Path(__file__).resolve().parent
    source = tutorial.parents[2]
    with tempfile.TemporaryDirectory(prefix="rdf-inference-", dir=Path.cwd()) as run:
        run = Path(run)
        for config in tutorial.glob("*.yaml"):
            shutil.copy(config, run)
        shutil.copy(source / "core/tests/cpp/cfg/test_model.onnx", run / "linear.onnx")
        settings = run / "inference.yaml"
        settings.write_text(settings.read_text().replace("threads: 1", f"threads: {args.threads}"))

        def execute(*command):
            subprocess.run(command, cwd=run, check=True)

        execute(sys.executable, source / "examples/signal-analysis/make_input.py")
        execute(args.executable.resolve(), settings.name)
        execute(sys.executable, tutorial / "verify.py")
        execute(args.plotter.resolve(), "--config", "plots.yaml")
        for output in ("sr-score.png", "sr-score.pdf"):
            if (run / output).stat().st_size < 100:
                raise RuntimeError(f"Plot output {output} is empty")
    return 0


if __name__ == "__main__":
    sys.exit(main())
