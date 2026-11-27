"""Relink the wide V+jets worker with selected action bookings omitted.

Use the same production compiler commands, source tree and linker object list
as the reference worker. All changed sources and objects live in --output.
Each .cmd input contains one shell-quoted compiler or linker command.
"""
import argparse
import shlex
import subprocess
from pathlib import Path


def omit_line(text, booking):
    matches = [line for line in text.splitlines() if line.strip().startswith(booking)]
    if len(matches) != 1 or not matches[0].endswith(");"):
        raise ValueError("Cannot isolate the expected action booking: " + booking)
    return text.replace(matches[0], "  // Worker qualification omits this independent action.")


def main(args):
    out = args.output.resolve()
    src = args.src.resolve()
    out.mkdir(parents=True, exist_ok=False)
    joint = omit_line((src / "JointHistogram.h").read_text(),
                      'FitHistogram::book(an,provider.captureBranch(),"joint_validation_fills"')
    if args.omit_joint:
        start = joint.index("    if (directJoint) {\n      const auto branch")
        end = joint.index('    const std::string name = "joint_hist_fills";', start)
        joint = joint[:start] + ('    if (!directJoint) throw std::logic_error('
                                 '"control requires direct response action");\n') + joint[end:]
    (out / "JointHistogram.h").write_text(joint)
    tnp = omit_line((src / "TagProbeStudy.cc").read_text(),
                    'FitHistogram::book(an,an.getDataFrameProvider().captureBranch(),"tnp_hist_fills"')
    (out / "TagProbeStudy.cc").write_text(tnp)
    (out / "BackgroundStudy.cc").write_bytes((src / "BackgroundStudy.cc").read_bytes())
    link = shlex.split(args.link.read_text().splitlines()[0])
    for name, recipe in (("TagProbeStudy.cc", args.tag_compile), ("BackgroundStudy.cc", args.background_compile)):
        cmd = shlex.split(recipe.read_text().splitlines()[0])
        cmd[cmd.index(str(src / name))] = str(out / name)
        obj = out / (name + ".o")
        cmd[cmd.index("-o") + 1] = str(obj)
        cmd[1:1] = ["-iquote", str(src)]
        subprocess.run(cmd, cwd=args.build_directory, check=True)
        matches = [i for i, arg in enumerate(link) if Path(arg).name == obj.name]
        if len(matches) != 1:
            raise ValueError("Ambiguous link object: " + str(obj))
        link[matches[0]] = str(obj)
    link[link.index("-o") + 1] = str(out / "worker")
    subprocess.run(link, cwd=args.build_directory, check=True)
    (out / "link.cmd").write_text(shlex.join(link) + "\n")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for option in ("src", "background-compile", "tag-compile", "link", "build-directory", "output"):
        cli.add_argument("--" + option, type=Path, required=True)
    cli.add_argument("--omit-joint", action="store_true", help="leave ordinary probe and framework actions only")
    main(cli.parse_args())
