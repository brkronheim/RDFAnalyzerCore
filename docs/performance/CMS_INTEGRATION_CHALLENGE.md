# CMS Integration Challenge

The challenge runs a single-muon search for a heavy resonance decaying to a
top-quark pair. Both implementations read the same public NanoAOD inputs,
apply 54 jet-energy and 24 weight variation directions per MC era, and fill
weighted mass histograms. The pinned upstream analysis is
`1c2ac57d5395034e1a708ad16ef19327c3750289`.
[Upstream CMS analysis](https://github.com/iris-hep/integration-challenge)

## Full TTree comparison

Grouped Core and packed Coffea each processed 6,830,355,418 entries in
13,521 files across 125 sample keys. Both used the same double-precision
mass calculation. The comparison checked per-source selection counts,
signed generator sums, and 1,252 weighted histogram slices, including
underflow, overflow, and sumw2.

| Metric | Grouped Core | Packed Coffea |
| --- | ---: | ---: |
| Condor source CPU, including failed attempts | 11.68 h | 42.87 h |
| Allocated source CPU time | 46.37 slot-hours | 129.39 slot-hours |
| Submission through verified merge | 2 h 04 m | 3 h 19 m |

The native worker used Core development commit
`08117ac48ab63f5b2ae21485c8a06dc1f330a3f1`, which contains the 1.2 analysis
runtime. The two campaigns used mixed hosts and different allocations.
Their CPU and elapsed times describe those deployments.

## Same-input CPU comparison

A separate run used the same local copy of one million top-quark-pair events,
all 78 variation directions, and one Intel Xeon E5-2650 v4 slot. The order
was reversed across two trials. Core and direct RDataFrame shared the same
compiled physics and allocator. The original and packed Coffea workers
agreed in every weighted bin.

| Worker | Analysis CPU time across two trials |
| --- | ---: |
| Core | 12.96–13.91 s |
| Direct RDataFrame | 13.54–14.86 s |
| Packed Coffea | 26.52–26.89 s |
| Standard Coffea 2026.11 | 121.76–128.42 s |

Packing reuses event selections and correction results and processes smaller
arrays of selected rows. These timings include the booked native analysis or
the Coffea Runner. Whole-process timing also includes worker setup and output.

## Input format comparison

A separate matched RNTuple cohort covered 638.8 million entries in 1,297
original files. The TTree and RNTuple workers reproduced the same weighted
histograms for that cohort. The verified conversion covers only part of the
original catalog.

## Code and receipts

The companion project is `brkronheim/RDFAnalyzerCMSIntegrationChallenge`.
Its third-stage report, reproduction guide, and full Coffea receipt describe
the source pins, host allocations, and physics checks. Use the
[Core 1.2 installation](../releases/v1.2.0/INSTALLATION.md) for a new build.
