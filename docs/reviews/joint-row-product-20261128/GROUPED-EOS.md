# Grouped transport of ten immutable D row shards

**SERIAL_GROUPED_EOS_VERIFIED.** The ten-shard native stream spent 11.02 s inside ten sequential `TFile::Open` calls. This experiment retained the same ten row files and replay order, and changed their physical placement. Two five-member ZIP_STORED files and one ten-member ZIP_STORED file represented two alternative layouts of precisely the same logical data. Each trial downloaded its complete group(s) serially over XRootD, verified the group checksum, extracted only the pinned ordered entries into bounded local temporary storage, verified each extracted row SHA-256, and ran the same native one-slot projector on CPU 27. Temporary downloads and extracted copies were removed after each trial. [Native EOS control](DISTINCT-EOS.md)

| Layout for all ten members | Timed remote transfers | App payload, B | Download, s | Verify and extract, s | Local projection worker, s | Through joint-bank output, s | Including physics checks, s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Native, one TFile per remote member | 10 XrdCl opens | 712,780 | — | — | — | 16.137 | — |
| Two stored groups of five | 2 whole-file copies | 718,051 | 4.968 | 0.016 | 0.615 | 5.601 | 5.755 |
| One stored group of ten | 1 whole-file copy | 718,029 | 2.560 | 0.006 | 0.615 | 3.181 | 3.289 |

The 1.76× end-to-end difference between the two grouped trials compares the same copy/verify/extract/project path. The 5.07× difference between native streaming and the ten-member group includes changing the access method. The native payload counts come from XrdCl close callbacks, while the downloaded archive lengths were verified by SHA-256. Neither includes protocol headers. Checks of remote placement, one-time publication and full readbacks precede the measured runs. Each layout ran once, in fixed order with recently accessed replicas. Separate subprocesses copied each group, so the absolute latency includes process startup, connection and authentication. These numbers qualify these layouts for this small remote case and do not establish an optimal group size.

The ROOT bank and the ten sorted event witness files agreed exactly with the local oracle in both trials. The holdout contained 448 of 1,715 admitted rows and 21,072 cells. Logical scientific identity remained `5fff281b71b9b963b32b6e63a40c82b2cdda2d8c8d001c5481fa2a8a57fd3381`. The independent physical manifest ID was `474acab0571de84c9fd8351950e61413f10830b5845bb45f1271917802ea6e39`. The three physical objects in the operator's new personal EOS namespace totaled 1,436,080 bytes. All were uploaded once and read back once; measured downloads transferred 1,436,080 additional archive bytes. No source NanoAOD or additional controls were uploaded. Building all three archives on local storage and running the checksum/order checks took 0.010 s. The largest measured layout needed at most 1,433,896 bytes for the downloaded ZIP and extracted row payloads together, plus local bank, witnesses and logs. Positional group selection is checked against the separately pinned logical index; archive names supply no input paths to the extractor.

### Replacement and failure isolation

A local follow-up used the actual replacement index `7abef0c9b6682f52f89c616f37264a5e3beb8c9545e525aaf4bee9bc3fa46ec2`. Its fourth row file changed and occupied 77,588 bytes. The two-group layout regenerated only 366,913 bytes (4.73 times the changed payload); its other group was byte-identical. The one-group layout regenerated 718,343 bytes (9.26 times the changed payload). Both layouts rejected a correct outer checksum for changed contents presented under the obsolete logical member list. Permuted members and an incorrect outer checksum also failed verification. The replacement check used no network.

For this fixture, retain an optional transport grouping experiment. The complete-group copy has a measurable advantage when reading all members repeatedly across this high-latency link. Its higher write amplification and whole-group download cost matter when partitions change or only one member is required. The logical product and its validation remain independently addressable per partition. A group loss affects recovery of its members from this particular replica and leaves the sealed scientific membership intact.

### Evidence and reproduction

Local receipts and the three retained group files are under `/data/users/bkronhei/rdf-boundary-product-qualification/partition-set/grouped-eos`. The personal EOS path is `/eos/user/b/bkronhei/rdf-boundary-d-grouped-20261128-5fff281b71b9` on `eoshome-b.cern.ch:1094`. Receipt SHA-256 values are `8a93a0c32d191388af45db8f021dfd2e80852b4d281498df08424e3a604f666a` for `manifest.json`, `16a251f5014e8ca78effc712543936c5e0ad8f16a5e4edf9d70ed12e9bf4d924` for `experiment.json` and `d23ea2a27b963bd897fc7930b8b67f2b44aabe91ac65bca3386a92d03e0b8829` for `replacement.json`. The retained [experimental harness](../../../examples/persisted-boundaries/partition-set/physical_groups.py) restricts the release index, sizes, member count, remote destination and local host. Its site operation refuses an existing output directory.

```bash
E=/tmp/rdfproduct-partset/examples/persisted-boundaries/partition-set/physical_groups.py
P=/data/users/bkronhei/rdf-boundary-product-qualification
/usr/bin/python3 "$P/facility/env.py" python3 "$E" "$P/partition-set"
/usr/bin/python3 "$E" --local-replacement "$P/partition-set"
```
