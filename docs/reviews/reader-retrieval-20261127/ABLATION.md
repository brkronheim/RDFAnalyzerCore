# Ordinary and specialized ROOT reader controls

The reference is the deployed specialized reader path on the qualified one-slot DY worker. The comparison changes the implementation of a bound Define-column reader. TTree reads, local foreground synchronization, the analysis, the allocator, payloads, input and output actions stay the same. These trials quantify the value of **existing** code. They cannot price the amount of CPU that a further change to the existing path could save.

## Release worker measurements

| Worker / implementation | Trials | Process wall | Process CPU | Pre-loop wall | Loop wall | Loop CPU | Post-loop wall | Peak RSS |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| DY, current | 4 | 76.078 | 75.703 | 10.412 | 65.175 | 64.917 | 0.483 | 901.6 |
| DY, stock | 4 | 88.197 | 87.787 | 10.170 | 77.433 | 77.142 | 0.474 | 902.1 |
| DoubleMuon, current | 4 | 17.209 | 17.125 | 1.712 | 15.449 | 15.410 | 0.049 | 631.6 |
| DoubleMuon, stock | 4 | 17.271 | 17.178 | 1.711 | 15.510 | 15.463 | 0.049 | 631.6 |

Times are seconds, reported as medians of fresh worker processes. RSS is the median peak in MiB. The two jobs process 281,121 local 2022 preEE DY+2-jets events and 2,315,223 DoubleMuon events, respectively. No entry-range subsampling, diagnostic callable counter or reader-call hook ran in these timed workers. The same `LD_PRELOAD` phase marker observed the public event-loop boundary in each process. Each worker completed exactly one measured loop. Timing includes all worker phases and excludes the separate physics comparison. [All individual wall/CPU phase measurements, CPU affinities, run order, links, input SHA-256 and RSS](evidence/ablation.json)

On CPU 20 the current DY worker used **13.8% less whole-process CPU** comparing the two medians. All four paired blocks favored current, with reductions of **24.0%, 19.2%, 25.8%, and 6.6%**. The current trials themselves ranged from 63.1–80.6 s CPU and the stock trials from 83.0–106.8 s. Concurrent activity on the shared host makes a precise transferable speedup inappropriate. On CPU 19 the DoubleMuon median difference was 0.3% CPU, with paired changes between −0.84% and +0.11%.

## What was removed in each arm

| Arm | Define entry-stamp storage at one slot | Bound column reader | On a repeated access to the same Define and entry |
|---|---|---|---|
| stock | ROOT's padded allocation | ROOT DSO | Calls virtual `Update`; the Define checks its entry. |
| stamp | Padded | Ordinary ROOT binding, framework `RDefineReader::GetImpl` override | Checks the stamp before the virtual update. |
| compact | One stamp | Ordinary binding, same guarded override | Same fast check as stamp, with a smaller stamp allocation. |
| current | One stamp | Eligible slot-zero Defines get the compact `ZeroReader`; others retain the guarded reader | Eligible readers check the stamp and use a prebound update target on a miss. |

The **stock** arm is an ordinary reader ablation within RDFAnalyzer's release build. It retains the optimized registry infrastructure and other native/allocator code common to the compared workers. Calling stock a vanilla ROOT analysis would misstate this experiment. The registry is recompiled from the release compile command after removing only `RDF_ROOT_PACKED_READER` for stock and stamp. That macro controls one-slot stamp allocation. Compact uses the release registry object. Relinking each treatment from the same worker objects also avoids rebuilding V+jets physics. The stock executable defines none of `ZeroReader::GetImpl`, `RDefineReader::GetImpl`, or the overridden `RColumnRegister::GetReader`; it resolves reader code in the ROOT DSO. Stamp and compact define only the guarded reader function. Current also defines the compact reader and lookup override. Release executables contain no reader-counter hooks. [Implementation of the bound reader](../../../core/root_compat/Root640PackedReader.cc) · [Entry guard](../../../core/root_compat/RootDefineReader.cc) · [Storage allocation](../../../core/root_compat/Root640Registry.cc)

Two additional matched campaigns help localize the DY difference. Each row uses one physical core for all arms. These are independent blocks with differing background load.

| Cohort | Trials per arm | Stock CPU | Guard with padded stamps | Guard with compact stamps | Current compact binding |
|---|---:|---:|---:|---:|---:|
| CPU 18, rotated triples | 3 | 95.04 | 85.16 | — | 67.03 |
| CPU 16, forward/reverse triples | 2 | — | 99.72 | 80.48 | 69.50 |

In the CPU 18 cohort current won each block against stock (24.8–30.2% CPU). The padded entry guard alone ranged from a 26.4% saving to a 6.9% loss against stock. In the CPU 16 cohort, holding the guarded reader fixed while using compact stamp storage saved 17.6% and 20.9%. Adding the compact reader binding with storage held fixed saved another 12.7% and 14.6% in those blocks. These conditional contrasts establish that storage layout and binding both matter on this worker. Their percentages cannot be summed across arms or interpreted as the self-time of an individual instruction.

The earlier HT10 control measured 12.29 s specialized versus 12.40 s ordinary in that setup. HT10 and this DY worker have different input, graph size, physical reader traffic, and relative setup/loop costs. A symbol's flat fraction in the fast binary does not bound the total regression if that path is replaced. Stock can move work into other symbols, including the many concrete Define updates and their cache checks. The between-binary change is evidence for the existing reader mechanism; it is not a measurement of the cost of the remaining hit path in isolation. [Earlier matched HT10 control](../observational-plan-20261127/README.md)

## Physics and input checks

Every timed result was compared outside the clock with the independent, previously qualified worker artifact. The check covers ROOT object names and classes, axes and labels, all populated THn coordinates and error squares, all TH1 cells with flows, entries, sums and variances, non-provenance job metadata, and exact skim contents where produced. All DY workers read **156,620,647 bytes in 1,462 file calls**; all DoubleMuon workers read **176,559,816 bytes in 3,135 file calls**. Each reported a local TFile with asynchronous foreground reads disabled. These are ROOT file calls and bytes, distinct from event-level RDF reader calls. [Comparison implementation](../../../scripts/compare_worker_products.py)

Separate full-plan qualifications used the same current and stock binaries. DY had three recorded actions and 129 lanes. Both leaf-bound plans have digest `456da64ddbcde9aab5e6af6fa2ed4805`, including the CMS product states. Both workers measured exactly **60,846 calls each** on b50 for nominal, AbsoluteUp and jerUp. DoubleMuon has the same ten recorded actions, including `DimuonMass_`, zero selected producers, and the bound digest `3c0514ad785fd01dcdfc0ea504d701f4`. No full-plan runs enter the disabled timing medians.

The V+jets packed-qualification fixture also ran against the two reader binaries. The dense and compact banks matched across 129 labels, validating 2,580 and 2,451 structural endpoints respectively. Exact dense packet parity covered 484 selected-union rows, 181 weight rows, two JES migrations and one JER migration. The nine winner vectors across nominal and both shape shifts and the selected event IDs were compared entry-wise via skim digests. Of the 484 entries, 318 had positive weights and 166 had negative weights. The 500-entry shadowed-column control preserved 129 opaque lanes. [Fixture and validation code](/tmp/rdf-plan-vjet/scripts/qualify_joint_plan.py)

## Reproduction and boundaries

The same Release objects were linked with GCC 11.5.0 for ROOT 6.40.04. The host was an Intel Xeon Gold 6326 with shared caches and frequency/power limits. One worker per affinity-pinned campaign, separate physical cores across campaigns, warmed local input, no enforced turbo frequency or exclusive host reservation. The independent CPU16/18 mechanism campaigns overlapped other diagnostic work, so the paired main experiment is the source for whole-worker comparisons. The JSON includes every successful timed trial, exact inputs and config hashes, binary fingerprints, relink commands, reference tree composition and per-arm symbol checks. It records the distinct CPU16/17 full-plan parity results separately.

Scratch material is in `/tmp/rdf-reader-study/ab`. `build.py` generated the initial three arms there, with the compact arm linked by removing only the packed reader object from the current link. `run.py` uses the checked-out public worker benchmark and comparison helpers. Run the following commands from the feature Core checkout with fresh output directories in a rebuilt scratch tree. The immutable input and analysis bundle paths used by the staged workers are recorded in the evidence.

```sh
source /tmp/rdf-release-coreonly-env.sh
export PYTHONPATH="$PWD/scripts:$PWD/core/python:$PYTHONPATH"
ab=/tmp/rdf-reader-study/ab
taskset -c 20 python "$ab/run.py" wide main
taskset -c 19 python "$ab/run.py" double main
taskset -c 18 python "$ab/run.py" wide decompose
taskset -c 16 python "$ab/run.py" wide allocation
taskset -c 16 python "$ab/run.py" wide trace
taskset -c 17 python "$ab/run.py" double trace
taskset -c 14 python /tmp/rdf-plan-vjet/scripts/qualify_joint_plan.py \
  --reference "$ab/wide-stock" --worker "$ab/wide-current" \
  --config /tmp/vjet-dy2-profile.pQNleD/base.yaml \
  --bundle /home/bkronhei/RDFAnalyzerCore/analyses/vjet-njetpt/run_cfg_run3_w50_nopdf_20261119/2022_preEE/bundle \
  --output "$ab/retrieval-parity"
```

Single-slot local TFile worker controls are the scope of the timing results. No new lifetime contract, private ABI specialization, caching policy or execution rewrite was implemented in the release workers. [Composition and release qualification of the starting integration](../evaluation-demand-20261127/GIT.md)
