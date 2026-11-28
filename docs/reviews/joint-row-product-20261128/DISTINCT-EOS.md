# Serial distinct-shard reads on CERN personal EOS

**SERIAL_DISTINCT_EOS_VERIFIED.** One Rubin worker on CPU 27 projected the first 1, 4 and 10 accepted Boundary D row files, in canonical partition order. Each prefix used one ROOT slot and the holdout edit `2,1,1,*,3`. The full set covers ten disjoint 2,000-entry intervals in the 2022 preEE DY file. Every prefix reproduced its local bank exactly, including schema, axes, occupied cells, signed weighted contents, squared weights and counts. The per-partition admitted and holdout event witnesses also matched. At width 10 the result had 1,715 admitted entries, 448 held-out entries and 21,072 occupied cells.

| Distinct files | Local median worker wall, s | EOS worker wall, s | Sum of TFile open wall, s | Sum of loop wall, s | Projector CPU, s | XrdCl payload, B | ROOT input bytes | Peak RSS, MiB |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0.57 | 2.818 | 1.870 | 0.563 | 0.750 | 64,053 | 92,042 | 531.2 |
| 4 | 0.58 | 7.175 | 4.881 | 1.388 | 0.831 | 296,178 | 324,167 | 568.4 |
| 10 | 0.60 | 16.137 | 11.017 | 3.042 | 0.968 | 712,780 | 740,769 | 580.9 |

There was one EOS measurement per width, in ascending order. The local median uses three native runs per width; EOS runs additionally emitted the source-owned event witnesses and XrdCl monitor records. The application's explicit open timer brackets each `TFile::Open`. Native XrdCl reported one matched open/close pair per requested file, the expected sizes and paths, and zero observed I/O errors. Aggregate worker wall excludes the separate upload, full readback and placement checks. One-time readbacks may have warmed caches. At ten shards, the explicit open calls alone consumed 68% of worker wall for 0.68 MiB of client payload. That makes a bounded grouped-file comparison worthwhile if this serial remote-read pattern is operationally important. The test does not determine a general packing target, cold latency or facility throughput.

The source index ID is `5fff281b71b9b963b32b6e63a40c82b2cdda2d8c8d001c5481fa2a8a57fd3381`. The ten distinct row objects occupy 715,867 bytes under the operator's personal directory `root://eoshome-b.cern.ch:1094//eos/user/b/bkronhei/rdf-boundary-d-distinct-20261128-5fff281b71b9`. Each was uploaded without overwrite and fully read back once for SHA-256. Placement took 57.23 s after directory creation. The three measured projections together read 1,073,011 XrdCl payload bytes. Pre/post file IDs, sizes and times matched the placement. All benchmark outputs, configurations and witness files stayed on Rubin.

The two machine-readable receipts live under `/data/users/bkronhei/rdf-boundary-product-qualification/partition-set/serial-eos`.

| Receipt | SHA-256 |
|---|---|
| `placement.json` | `cc159e8c1bada6262851ea7930c84f337d4460017e93ff261e6fe683ff38a185` |
| `serial.json` | `b768b21479dbd792ad60e873ca377a080b03d11d7cc91ea9768496e3d8c4443a` |

The release-specific harness is [serial_eos.py](../../../examples/persisted-boundaries/partition-set/serial_eos.py). It uses only the verified row objects for placement and invokes the archived native projector and XrdCl 5.7.2 monitor for measurement. Its `stage` operation reserves a new directory, and `measure` rejects already-consumed prefixes. These commands document the runs that produced the receipts.

```bash
E=/tmp/rdfproduct-partset/examples/persisted-boundaries/partition-set/serial_eos.py
P=/data/users/bkronhei/rdf-boundary-product-qualification
/usr/bin/python3 -I "$E" stage "$P/partition-set"
/usr/bin/python3 "$P/facility/env.py" python3 "$E" measure "$P/partition-set"
```
