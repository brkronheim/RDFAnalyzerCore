# Second-site runtime

The statistical release starts with archived per-sample histogram banks. The external scientific runtime consists of a named unpacked EL9 image and five versioned x86_64 CVMFS package trees. The image supplies the system loader, C++ toolchain and shell utilities. ROOT and the Python interpreter remain external because CERN distributes these substantial trees. The Python analysis libraries travel in the sealed controller archive. No CMS payload service, mutable Python index, remote replica, user credential, checkout, EOS mount or build download is used in the fit-input calculation.

| Component | Required CVMFS path |
|---|---|
| EL9 image | `/cvmfs/unpacked.cern.ch/.flat/16/1615182eacbdf99a33a79a0afccea9237f677d770cc7b46f9961bb3888202b1a` |
| ROOT / PyROOT 6.40.04 | `/cvmfs/sft.cern.ch/lcg/app/releases/ROOT/6.40.04/x86_64-almalinux9.8-gcc115-opt` |
| Python 3.12.11 | `/cvmfs/sft.cern.ch/lcg/releases/Python/3.12.11-531c6/x86_64-el9-gcc11-opt` |
| TBB | `/cvmfs/sft.cern.ch/lcg/releases/tbb/2020_U2-2e3ca/x86_64-el9-gcc11-opt` |
| VDT | `/cvmfs/sft.cern.ch/lcg/releases/vdt/0.4.4-f1a43/x86_64-el9-gcc11-opt` |
| xxHash | `/cvmfs/sft.cern.ch/lcg/releases/xxHash/0.8.2-cf6e8/x86_64-el9-gcc11-opt` |

`environment/verify.py STAGE` verifies the image's immutable location and nine toolchain/OS file hashes. It also verifies every file, directory mode and link in the five trees against `environment/external.json`. The software trees total 1,104,616,658 bytes. A cold site may need to populate its shared CVMFS cache over its normal site service. A missing object or mismatched byte stops qualification before physics. The catalog revision fields document the publisher's state at seal time. Re-verification binds to the named content independent of later catalog revisions.

The system bootstrap needs Linux x86_64, a working host Python 3 (tested with 3.9), a CVMFS client with both repositories, and a site-approved container launcher. Preflight tries Bubblewrap, Apptainer, then the compatible `singularity` executable. Each must pass a live probe for private networking, private temporary files, hidden AFS/CMS-data paths and a read-only campaign mount. Supplying `--backend` selects one explicitly. Unsupported isolation fails before physics. Within the container the interpreter, GCC, ROOT, NumPy and uproot versions must match the release. The package verifier checks each embedded Python file during extraction into a fresh mode work directory (151 MiB). Always execute both modes in fresh work directories.

Programmatic launch from a verified, materialized release uses the following API.

```sh
/usr/bin/python3 -I "$STAGE/site/launch.py" preflight "$STAGE" "$WORK"
/usr/bin/python3 -I "$STAGE/site/launch.py" run "$STAGE" "$WORK" -- root-config --version
```

`preflight.json` records the chosen backend, observed host/kernel, exact external identities, imported versions and isolation probe. In the isolated process the release lives at `/campaign` (read-only) and the mode directory at `/work`. The launcher sets the environment explicitly, including `PATH` and `PYTHONPATH`. The outer statistical-release bootstrap invokes this interface and checks the fit inputs. The standalone runtime probe qualifies software availability only.

CERN documents the use of unpacked CVMFS images with Singularity/Apptainer on lxplus. The exact site kernel policy, release-object retention and usable namespace options are measured on the second site. Keep transfer and return files in storage reachable after logging out. Use a fresh execution directory on the selected node with sufficient space for extraction and both modes. [CMS container documentation](https://cms-sw.github.io/singularity.html) · [Apptainer mount control](https://apptainer.org/docs/user/latest/bind_paths_and_mounts.html)
