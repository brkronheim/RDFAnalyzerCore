#!/usr/bin/env python3
"""Relink a private diagnostic twin of an existing native ROOT 6.40.04 worker."""

import argparse
import json
from pathlib import Path
import shlex
import subprocess


ADAPTERS = ("Root640Registry.cc", "Root640PackedReader.cc", "RootDefineReader.cc")


def output_argument(argv):
    if argv.count("-o") != 1:
        raise ValueError("Expected one explicit -o in the build command")
    return argv.index("-o") + 1


def build(args):
    commands = json.loads(args.compile_commands.read_text())
    link = shlex.split(args.link_command.read_text())
    dest = args.output.resolve()
    # Validate the matched object mix before doing any builds.
    adaptations = []
    for name in ADAPTERS:
        matches = [e for e in commands if Path(e["file"]).name == name]
        indices = [i for i, argument in enumerate(link) if Path(argument).name == name + ".o"]
        if len(matches) != 1 or len(indices) != 1:
            raise ValueError(f"Expected one compile command and one explicitly linked object for {name}")
        entry = matches[0]
        argv = list(entry["arguments"]) if "arguments" in entry else shlex.split(entry["command"])
        if "-DRDF_EXPECT_ROOT_VERSION=64004" not in argv:
            raise ValueError("Requires the audited 6.40.04 native adapters")
        amatch = Path(argv[output_argument(argv)])
        link_obj = Path(link[indices[0]])
        if ((Path(entry["directory"]) / amatch).resolve() !=
                (args.link_directory / link_obj).resolve()):
            raise ValueError(f"Link and compile commands use different objects for {name}")
        output = dest / amatch.name
        argv[output_argument(argv)] = str(output)
        argv.insert(1, "-DRDF_READER_COUNTS=1")
        adaptations.append((argv, entry["directory"]))
        link[indices[0]] = str(output)
    link[output_argument(link)] = str(dest / "worker")
    dest.mkdir(parents=True, exist_ok=False)
    for command, directory in adaptations:
        subprocess.run(command, cwd=directory, check=True)
    subprocess.run(link, cwd=args.link_directory, check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compile-commands", required=True, type=Path)
    parser.add_argument("--link-command", required=True, type=Path,
                        help="File containing the original worker link command (shell-quoted argv)")
    parser.add_argument("--link-directory", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path, help="New private output directory")
    build(parser.parse_args())
