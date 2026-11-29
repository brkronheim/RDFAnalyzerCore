"""Production planning, execution, and artifact services for RDFAnalyzerCore."""

from pathlib import Path

PYTHON_ROOT = Path(__file__).resolve().parents[1]
SOURCE_LAYOUT = (PYTHON_ROOT / "controller/CMakeLists.txt").is_file()
REPOSITORY_ROOT = PYTHON_ROOT.parents[1] if SOURCE_LAYOUT else PYTHON_ROOT.parent


def boundary_d_workflow(name):
    """Locate a supported Boundary D Snakemake stage in a checkout or install."""
    if name not in ("WholeSources", "ReplayBatches"):
        raise ValueError(f"Unknown Boundary D workflow stage: {name}")
    relative = (Path("examples/persisted-boundaries/partition-set") if SOURCE_LAYOUT
                else Path("share/rdfanalyzer/snakemake/boundary_d"))
    return (REPOSITORY_ROOT / relative / f"{name}.snakefile").resolve(strict=True)
