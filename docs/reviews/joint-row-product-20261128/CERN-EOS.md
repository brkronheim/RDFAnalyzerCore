# CERN personal EOS Boundary D qualification

`CERN_EOS_SINGLE_WORKER_VERIFIED`. The authorised operator's CERN area had 153.21 GB of remaining space before staging. The three test objects occupy **507,841,955 bytes** in a new private namespace. Each was uploaded without overwrite and independently SHA-256 verified after one full XRootD readback. Readback copies were temporary local files. EOS placement is a tested replica and leaves the sealed product and its release authority unchanged.

- Endpoint `root://eoshome-b.cern.ch:1094/`
- Directory `/eos/user/b/bkronhei/rdf-boundary-d-eos-20261128-07976e27-b3a1344b`
- Payloads `DY-07976e27b0bb.root` (506,177,171 B), `rows-5d498ca54009.root` (656,576 B), and `evidence-b3a1344bbec0.tar.gz` (1,008,208 B)
- Product `b3a1344bbec040f6085eb9537a7a6f951f31ebcc0a91ff09515747c5045667c2`
- Placement receipt SHA-256 `6a8dd50f9d725890db99317d512d23c7225ba9627aa795b6bfc2f68d452af63c`

Both read and publication used native XRootD with the existing grid proxy from Rubin. File IDs, sizes and change/modify times matched the placement receipt before and after the measured reads. The separate UMD Hadoop/XRootD test stays blocked on access. For the personal EOS path convention see the [CERN CMS workbook](https://twiki.cern.ch/twiki/bin/view/CMSPublic/WorkBookChapter1).

## Serial observations from Rubin

The measured pair ran fresh followed by direct TTree replay, one worker and one RDF slot at a time on CPU 27. It used the qualified DY `Events[0,20000)` and terminal edit `2,1,1,*,3` with ROOT 6.40.04 and the pinned CMS XrdCl 5.7.2 runtime. Staging used the Rubin system 5.9.8 client. Fresh execution selected ROOT's native TNetXNGFile reader. Both measured outputs matched the pinned bank exactly, including axes, cells, fill counts, signed content and variances. Replay retained 448 rows and 21,072 occupied cells. The remote TTree hash binds the full serialized event identities and row packets.

| Access and format | Workers | Worker wall | Worker CPU | ROOT-reported bytes | XrdCl payload bytes | Peak RSS | Physics |
|---|---:|---:|---:|---:|---:|---:|---|
| Rubin ext4, fresh NanoAOD TTree | 1 | 13.22 s | 12.96 s | 12,945,174 | — | 819.0 MiB | Exact |
| Rubin ext4, verified D TTree replay | 1 | 1.21 s | 1.05 s | 686,500 | — | 523.3 MiB | Exact |
| CERN EOS, fresh NanoAOD TTree | 1 | 16.68 s | 13.21 s | 12,948,445 | 12,883,408 | 822.6 MiB | Exact |
| CERN EOS, direct D TTree projection | 1 | 4.00 s | 0.93 s | 689,723 | 661,734 | 537.7 MiB | Exact |

On EOS, native replay was 4.17 times faster in worker wall time, with 14.2 times lower CPU and 19.5 times fewer XrdCl payload bytes. The local ext4 replay includes product verification in its wall time. The EOS direct-native timings exclude its separately recorded placement checks and 0.79 s local product verification. With those recorded checks charged, the measured components sum to about 18.15 s fresh and 7.08 s replay. Sidecars were verified against the published product and the readback of the EOS sidecar object. The timed projector used the verified local labels and schema while reading row packets from the remote TTree URL. The one-time full placement readback stays outside either timing.

Fresh read used one XrdCl open on `eosfst-triton.cern.ch:1103` with four scalar reads and one vector read covering 495 segments. Replay used two opens on `p06636710y87073.cern.ch:1102`, ten scalar reads and one vector read with two segments. The monitor recorded zero I/O error callbacks. The two observed login spans were 0.65 and 0.36 s fresh, and 0.71 and 0.36 s replay. These spans cover connection/login and do not establish total per-file open time or every transparent retry. Replay booking took 2.97 s. Its event loop took 0.88 s wall and 0.35 s CPU. Fresh logged 16.39 s analysis wall and one event loop. A separate fresh loop CPU/wall decomposition was unavailable in this worker.

The first fresh diagnostic run also matched the reference and took 16.53 s. It lacked monitor callbacks. An exploratory replay of the small TTree validated the monitor configuration before the recorded matched pair. Placement and diagnostics may have warmed cache state. XrdCl payload metrics exclude protocol overhead and say nothing about EOS backend disk throughput. Only one measured pair, in fixed order, is represented here. No multi-worker ladder, scheduler job, or Condor qualification ran.

## Reproduction and evidence

The one-shot staging example refuses to overwrite the namespace. The serial driver uses a new local work subdirectory. Running it again would produce another serial pair. The checked-in scripts and monitor are in `examples/persisted-boundaries/cern-eos`. All network stages use the active credential without recording its contents or forwarding it to another process host.

```bash
P=/data/users/bkronhei/rdf-boundary-product-qualification
D="$P/cern-eos"
E=/tmp/rdfproduct-xrootd/examples/persisted-boundaries/cern-eos
XRD=/cvmfs/cms.cern.ch/el9_amd64_gcc11/external/xrootd/5.7.2-bdeecf35946e4279bb4e035d424d9ff2
g++ -std=c++17 -O2 -fPIC -shared -I"$XRD/include/xrootd" "$E/xrd_monitor.cc" -o "$D/xrd_monitor-5.so"
/usr/bin/python3 "$P/facility/env.py" python3 "$E/run_pair.py" "$D" --work-name pair-repeat
```

The staging and placement log, exact per-arm receipts, stdout and ROOT outputs are under `$D` outside Git. The compact evidence archive omits the ROOT binaries and raw data. No concurrent CERN EOS run is prepared or authorised by this serial result. The original blocked UMD authorization scope remains separate.
