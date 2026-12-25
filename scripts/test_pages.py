"""Check Pages source or build and verify the documentation in a temporary directory."""

import argparse
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
PAGES_IMAGE = "ghcr.io/actions/jekyll-build-pages:v1.0.13"
BASE_PATH = "/RDFAnalyzerCore"

FENCE = re.compile(r"^[ \t]*(`{3,}|~{3,})(.*)")
LIQUID = re.compile(r"{%-?\s*(raw|endraw)\s*-?%}|{{|{%")


def source_errors(docs):
    for page in sorted(docs.rglob("*.md")):
        if "doxygen" in page.relative_to(docs).parts:
            continue
        fence = None
        raw = False
        for number, line in enumerate(page.read_text(encoding="utf-8").splitlines(), 1):
            marker = FENCE.match(line)
            if marker and fence is None:
                fence = marker[1]
                continue
            if marker and marker[1].startswith(fence) and not marker[2].strip():
                fence = None
                continue
            for token in LIQUID.finditer(line):
                if token[1] == "raw" and not raw:
                    raw = True
                elif token[1] == "endraw":
                    raw = False
                elif fence and not raw:
                    yield f"{page.relative_to(docs)}:{number}: wrap the fenced Liquid-like example in a raw block"
                    break


def render(work, engine, image):
    settings = ["JEKYLL_ENV=production", "PAGES_REPO_NWO=brkronheim/RDFAnalyzerCore"]
    command = 'cd "$BUNDLE_APP_CONFIG" && exec github-pages build --source /work/docs --destination /work/site'
    if engine == "apptainer":
        image = image if Path(image).is_file() else f"docker://{image}"
        args = ["apptainer", "exec", "--cleanenv", "--bind", f"{work}:/work",
                "--env", ",".join(settings), image, "sh", "-c", command]
    else:
        args = [engine, "run", "--rm", "--user", f"{os.getuid()}:{os.getgid()}",
                "--volume", f"{work}:/work:Z"]
        if engine == "podman":
            args.extend(["--userns=keep-id"])
        for setting in settings:
            args.extend(["--env", setting])
        args.extend(["--entrypoint", "sh", image, "-c", command])
    subprocess.run(args, check=True)


def build_pages(engine, image):
    with TemporaryDirectory(prefix="rdf-pages-test-") as directory:
        work = Path(directory)
        docs = work / "docs"
        shutil.copytree(ROOT / "docs", docs, ignore=shutil.ignore_patterns(
            "doxygen", "search.json", ".jekyll-cache", ".sass-cache", "vendor"
        ))
        with (docs / "_config.yml").open("a", encoding="utf-8") as config:
            config.write(f'\nbaseurl: "{BASE_PATH}"\nurl: "https://brkronheim.github.io"\n')
        doxygen = (ROOT / "Doxyfile").read_text(encoding="utf-8")
        doxygen += f'\nOUTPUT_DIRECTORY = "{docs / "doxygen"}"\n'
        subprocess.run(["doxygen", "-"], input=doxygen, cwd=ROOT, text=True, check=True,
                       stdout=subprocess.DEVNULL)
        subprocess.run([sys.executable, docs / "build_search_index.py"], check=True)
        render(work, engine, image)
        subprocess.run([sys.executable, ROOT / "scripts/check_pages.py",
                        work / "site", "--base-path", BASE_PATH], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-only", action="store_true")
    parser.add_argument("--engine", choices=("docker", "apptainer", "podman"))
    parser.add_argument("--image", default=PAGES_IMAGE)
    args = parser.parse_args()

    errors = list(source_errors(ROOT / "docs"))
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print("Pages source examples passed.", flush=True)
    if args.source_only:
        return 0

    engine = args.engine or next(
        (candidate for candidate in ("docker", "apptainer", "podman") if shutil.which(candidate)), None
    )
    if not engine or not shutil.which(engine) or not shutil.which("doxygen"):
        parser.error("a full Pages test requires Doxygen and Docker, Apptainer, or Podman")
    build_pages(engine, args.image)
    return 0


if __name__ == "__main__":
    sys.exit(main())
