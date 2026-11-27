# DY campaign runtime and source restoration

The release uses a Linux x86-64 kernel, an unprivileged user namespace, Bubblewrap and CVMFS. The host Python launcher only selects mounts and starts the isolated process. Its scientific processes obtain `/usr` and `/etc` from the published CMS EL9 image object `1615182eacbdf99a33a79a0afccea9237f677d770cc7b46f9961bb3888202b1a`. The launcher clears its environment and creates private process, network and mount namespaces, an empty HOME and fresh tmpfs. The campaign is mounted read-only at `/campaign` and a separate output directory is writable at `/work`. The isolation probe saw only the loopback interface and could not access the original checkout, scratch workers or CMS payload repository. [Probe and rebuild receipts](qualification.json)

Nine versioned CVMFS prefixes supply ROOT 6.40.04, Python 3.12.11, XRootD, Boost and numerical libraries. Verification reads **33,069 regular files and 1,340,904,232 bytes** and computes the SHA-256 of the names, types, modes, link targets and individual file digests using a deterministic traversal of each package. Checks on image bytes include the compiler, linker, shell and C runtime. The immutable unpacked object path and trusted CVMFS publication supply the remaining image identity. The receipt records observed repository catalog hashes and revisions. A later catalog can be used if it still serves the recorded objects. The mount is an external recovery dependency: retain or mirror these packages if the deployment cannot depend on CERN retention. The host kernel, CPU and namespace launcher are environment requirements. [Package receipts](external.json) · [Effective environment](runtime.json)

## Restore

The top-level campaign driver orchestrates these steps. They can also be run separately on an already verified release:

```bash
python3 "$campaign/environment/verify.py" "$campaign"
mkdir "$output"
python3 "$campaign/environment/isolate.py" "$campaign" "$output" -- /bin/bash /campaign/environment/rebuild.sh
```

The source helper reads `source/sources.json` and installs 14 exact Git commits, trees and blobs in empty repositories. Source history before each released revision is unnecessary. All reached gitlinks in this source slice were present. The clean release includes no patches. For a release that requires tracked changes, the capture command can explicitly archive the binary patch with its own digest and final materialized Git tree. Checkout validates both the original commit/tree and the resulting staged tree. Include generated or required untracked files as separate campaign objects. The small AGC model consumer and its CMake definition are examples. Prepared recipes must identify their source inputs explicitly.

```bash
python3 sources.py new-source-directory \
  --repo core=/checkout/core --repo core/extensions/cms=/checkout/cms \
  --repo core/analyses/vjet-njetpt=/checkout/vjet
python3 sources.py new-source-directory fresh-destination
```

The rebuild uses the offline ONNX Runtime headers and shared objects included with the campaign, GCC 11.5.0, GNU C++17, CMake 3.31.8 and Release flags. Core, CMS, XrdAdaptor and both consumers are compiled from scratch. The separate replay binary relies on the archived RDFXrdAdaptor. Rebuild verification puts `/work/build/core/xrd` first in the loader path. `ldd` resolved the freshly compiled adaptor there. The CMake-built V+jets, CMS and AGC libraries and programs used ordinary RDF execution. The first independent rebuild passed the real worker and fit-bank comparisons and the AGC projection, event and histogram checks. A repeat from an empty source/build directory completed both targets in 230.26 s.

The sources, model data, ROOT and normalized outputs remain ordinary recoverable objects with different roles. The source pack by itself does not recover missing data or payload bytes. The package checks and unprivileged namespace prevent accidental lookup in old development directories. They do not authenticate an executable provided by an untrusted publisher.
