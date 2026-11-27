# W50 second-site qualification

**For a retry after the lxplus999 linker preflight failure, use the [corrected release and small transfer](LINKER-RETRY.md).** The commands below describe the original release.

## LXPLUS TRANSFER MANIFEST

Transfer one mandatory file. The source path is `/home/bkronhei/rdf-campaign-releases/multisite-20261127/rdf-vjets-lxplus-2022preEE.tar.gz`. Filename `rdf-vjets-lxplus-2022preEE.tar.gz`, 262,794,724 bytes, SHA-256 `42800514e0307bbb1f10d1eb89d030e332a773c7f2c471dbfde4cad37414c32c`. The archive contains the bootstrap, manifest and content store, the 66 merged banks and historical authorities, projection sources, compiled writer, original statistical reference, Python analysis libraries and the return verifier. There are no optional transfer files. The hashed CVMFS dependencies are listed in the report and in the manifest.

## COMMANDS TO COPY TO LXPLUS

Run on the source machine in Bash. Keep this shell for the SSH and copy-back steps. The transfer takes about 251 MiB of persistent space. Reserve 2 GiB of executable scratch on one x86-64 lxplus node.

```bash
read -rp 'CERN username: ' CERN_USER
export CERN_USER
B=/home/bkronhei/rdf-campaign-releases/multisite-20261127
A=rdf-vjets-lxplus-2022preEE.tar.gz
(cd "$B" && printf '%s  %s\n' 42800514e0307bbb1f10d1eb89d030e332a773c7f2c471dbfde4cad37414c32c "$A" | sha256sum -c -) &&
ssh "${CERN_USER}@lxplus.cern.ch" 'mkdir -p "$HOME/rdf-vjets-site-20261127"' &&
scp "$B/$A" "${CERN_USER}@lxplus.cern.ch:rdf-vjets-site-20261127/"
```

## COMMANDS TO RUN ON LXPLUS

Paste this whole block in the source shell. It executes on one lxplus node, so scratch remains available for both modes. The command verifies the archive, materializes a fresh copy and performs mandatory external and isolation preflights before each mode. Replay runs the shipped shape writer. Rebuild compiles it from source with GCC in the pinned image. Both regenerate fit inputs from the merged samples and check their meaning and bytes.

```bash
ssh "${CERN_USER}@lxplus.cern.ch" 'bash -s' <<'LXPLUS'
set -euo pipefail
keep="$HOME/rdf-vjets-site-20261127"
cd "$keep"
a=rdf-vjets-lxplus-2022preEE.tar.gz
printf '%s  %s\n' 42800514e0307bbb1f10d1eb89d030e332a773c7f2c471dbfde4cad37414c32c "$a" | sha256sum -c -
test ! -e lxplus-restoration-results.tar.gz || { echo 'Move the previous results archive aside before retrying.'; exit 2; }
scratch=$(mktemp -d "${TMPDIR:-/tmp}/rdf-vjets.XXXXXXXX")
printf 'Fresh node-local directory: %s\n' "$scratch"
df -h "$scratch"
tar -xzf "$a" -C "$scratch"
rc=0
env -i PATH=/usr/bin:/bin HOME="$scratch" LANG=C /usr/bin/python3 -I \
  "$scratch/rdf-vjets-lxplus/site_test.py" run --site lxplus --mode both \
  --expect 38a439209206cecc5e7f6ff3e8381826762914f124518bc5c5695574306289bf \
  --work "$scratch/run" --results "$keep/lxplus-restoration-results.tar.gz" || rc=$?
if test -f lxplus-restoration-results.tar.gz; then
  sha256sum lxplus-restoration-results.tar.gz | tee lxplus-restoration-results.tar.gz.sha256
fi
exit "$rc"
LXPLUS
```

## EXPECTED LXPLUS SUCCESS OUTPUT

The result archive path and its run-specific digest print first. These are the scientific success lines:

```text
release_id=38a439209206cecc5e7f6ff3e8381826762914f124518bc5c5695574306289bf
statistical_model_id=8260de9ad8c94267501539463981e75f7020b681655ee08cffad29ce70518ae1
samples=66 processes=3 channels=2 shapes=50 nuisances=6
coverage={"complete":66}
modes=replay,rebuild physics_comparison=PASS
SECOND_SITE_RESTORED
```

Coverage refers to historically prepared worker partitions. The actual lxplus run is pending.

## COMMANDS TO COPY RESULTS BACK

Run on the source machine. Returning the compact archive and its checksum is sufficient, including for a failed run. The independent verifier opens both returned cards and ROOT shapes with the trusted release in locally qualified isolation and checks their science reports, identities and coverage. On success it finishes with `RETURNED_FIT_INPUTS_VERIFIED`.

```bash
(
set -euo pipefail
B=/home/bkronhei/rdf-campaign-releases/multisite-20261127
mkdir -p "$B/returned"
cd "$B/returned"
remote="${CERN_USER}@lxplus.cern.ch:rdf-vjets-site-20261127"
scp "$remote/lxplus-restoration-results.tar.gz" "$remote/lxplus-restoration-results.tar.gz.sha256" .
sha256sum -c lxplus-restoration-results.tar.gz.sha256
/usr/bin/python3 -I "$B/transfer/rdf-vjets-lxplus/site_test.py" verify-results \
  --site lxplus --expect 38a439209206cecc5e7f6ff3e8381826762914f124518bc5c5695574306289bf \
  --results "$PWD/lxplus-restoration-results.tar.gz" --scratch "$B/dev"
)
```

## LXPLUS FAILURE TRIAGE

| Failure | Check on lxplus |
|---|---|
| Transfer damaged or old file | `cd ~/rdf-vjets-site-20261127 && sha256sum rdf-vjets-lxplus-2022preEE.tar.gz`. Repeat the transfer if the digest differs. |
| CPU, Python, container policy | `uname -m; /usr/bin/python3 --version; command -v bwrap apptainer singularity`. Use x86_64 and system Python 3.9+. A working backend must pass the network and mount probes. |
| Missing mount, compiler, wrong runtime, loader or PyROOT import | `ls -ld /cvmfs/{sft,unpacked}.cern.ch`. Inspect `tar -xOzf ~/rdf-vjets-site-20261127/lxplus-restoration-results.tar.gz replay/preflight.json` (use `rebuild/preflight.json` for that mode). The preflight compares package hashes, imports, compiler and ROOT versions. |
| Disk, AFS quota, or native executable denied | `df -h "${TMPDIR:-/tmp}" "$HOME"; findmnt -T "${TMPDIR:-/tmp}" -no TARGET,OPTIONS; fs lq "$HOME"`. Use writable, executable node-local scratch. |
| Failed qualification after launch | `tar -xOzf ~/rdf-vjets-site-20261127/lxplus-restoration-results.tar.gz return.json`. Return the failure archive and checksum using the same copy commands. Keep a previous result under a distinct name before retrying. |

### Optional Combine smoke test

This is outside the transfer and required external set. In a separately provisioned Combine v9.2.1 shell on lxplus, after a successful run, these commands exercise its minimizer on the returned rebuild product. They do not fetch or install anything. Local evidence used the same commands on both modes. Host-only optional Combine setup is specific to the user's installation.

```bash
(
set -euo pipefail
command -v text2workspace.py combine
work=$(mktemp -d "${TMPDIR:-/tmp}/rdf-fit.XXXXXXXX")
tar -C "$work" -xzf "$HOME/rdf-vjets-site-20261127/lxplus-restoration-results.tar.gz" rebuild/model/card.txt rebuild/model/shapes.root
cd "$work/rebuild/model"
text2workspace.py card.txt -o workspace.root
combine -M MultiDimFit workspace.root --algo none --saveFitResult --saveNLL -n RDFMulti
)
```
