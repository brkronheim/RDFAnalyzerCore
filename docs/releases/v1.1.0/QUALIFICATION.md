# v1.1.0 qualification receipt

The checked Core and CMS release branches are `release/v1.1.0`. The
release tags are Core `v1.1.0` and CMS `rdfanalyzer-v1.1.0`. The qualification
used CMS `3f4712aea1bb43844d0c7131337a6eeae563594d` at integration API
level 1. The build used ROOT 6.40.04 and ONNX Runtime 1.24.1 on EL9.
The [source pins](SOURCE-PINS.json) record the rest of the paired environment.

The release lock now selects CMS `00409759f0f7f901f5a4dd18734c2ddcfdd80b69`.
Its only change selects the paired Core release and ROOT 6.40.04 in CERN
GitLab CI. Core also adds the CI requirements used by `CmsNativeAuthoringTest`
and updates the GitHub runner environment. These CI changes follow the
qualification runs described below.

- Core `00f9c9b56cffbc58ce73da437abf59c534f5ed96` was the initial
  executable candidate. Its direct child
  `0d716c0a73ba897e151729fde4a86e463c399f33` changes only the migration
  guide and release notes. It changes zero executable files,
  configuration, tests or dependency pins.
- Core `317b2dedd1f1517b10254d16e35845741a23585a` adds a setup guard
  for unsupported ONNX tensor element types. A real integer-output
  export previously exposed an integer buffer as a floating-point score.
  The runtime now requires float32 model inputs and outputs. Regression
  fixture setup was corrected in
  `b43002fa7858eedd8f68170897347bba71ef7ca1`. The
  full paired CTest run included the runtime guard and corrected fixture.
  The owner revision file records the final documentation commit.

## Inference

The checks compared ordinary and bundled scores for nominal-only input,
distinct varied rows, bitwise duplicates, multiple tensors including an
input mask, and multiple scalar outputs. They exercised eligibility
migration, sentinels, events with every state ineligible, mapping scores
back to the original systematic columns, and weight-only states with
unchanged packed inputs. Layout tests covered dynamic dimensions,
explicit fixed batches and ordinary fallback for unsupported batch
layouts. The guard covers the current float32 tensor interface.
Row identity includes all packed tensor values, including model masks
and signed zero. Each tensor's effective non-batch shape is fixed for
that evaluation. Comparisons covered one and two ROOT slots. Reuse is
event-local. The SOFIE batch callable check used 2,000 events across two
slots and observed 1,500 calls and 2,500 rows, with sentinels and output
alignment checked. Scalar SOFIE registrations retain independent
evaluation. The ND histogram checks included selection and bin migration,
flow bins and weighted variances.

Compatible dimensions alone do not establish independence from batch
composition. For a batch-sensitive export, set `systematicBundle: off`
in its ONNX configuration. Compare ordinary and bundled scores,
eligibility and templates on the same events and variations. When the
model uses `selectionMaskColumn`, use equivalent `runVar` gating for the
ordinary compatibility comparison. See the [inference guide](../../ONNX_IMPLEMENTATION.md#same-event-systematic-inference).

### Bounded CPU comparison

Counts are actual ONNX Runtime invocations and evaluated rows for 1,000
events per configuration. The varied fixtures include kinematic shifts,
eligibility changes, exact duplicates and weight-only variations.
Timings and peak RSS are medians of three alternating fresh processes
pinned to one logical CPU. Times are seconds. RSS is MiB. The warm event
loop is measured after rebooking actions following the first pass.
End-to-end time covers construction, JIT, first execution and extraction
through the first pass.

| Model and workload | ORT calls off → auto | Rows off → auto | Warm loop off → auto | End-to-end off → auto | Peak RSS off → auto |
| --- | ---: | ---: | ---: | ---: | ---: |
| Dense, nominal, 30k events | 800 → 800 | 800 → 800 | 0.143 → 0.145 | 1.210 → 1.315 | 590 → 592 |
| Dense, varied, 30k events | 3,100 → 900 | 3,100 → 2,300 | 0.562 → 0.324 | 1.579 → 2.033 | 592 → 607 |
| Masked particle model, nominal, 30k events | 800 → 800 | 800 → 800 | 0.483 → 0.437 | 1.918 → 1.559 | 595 → 595 |
| Masked particle model, varied, 30k events | 3,900 → 900 | 3,900 → 3,100 | 2.040 → 1.474 | 3.091 → 3.210 | 597 → 612 |
| Trained VH classifier, nominal, 15k events | 800 → 800 | 800 → 800 | 0.088 → 0.088 | 1.083 → 1.042 | 591 → 591 |
| Trained VH classifier, varied, 15k events | 3,100 → 900 | 3,100 → 2,300 | 0.638 → 0.144 | 2.120 → 1.721 | 592 → 608 |

The dense and masked particle networks are fixtures. The VH classifier
is a trained analysis export. Each varied workload avoided 800 duplicate
rows per 1,000 events. Weight-only states added zero rows. The largest
score difference in the recorded single-slot checks was
`1.08e-6`. Histogram bin contents and sumw2, including flows, matched
exactly. Nominal-only jobs made the same calls and used the ordinary
path. The varied dense and particle fixtures took longer end to end on
these short jobs despite faster warm loops. The results characterize
these models and workloads. Production throughput depends on model,
graph startup and job length.

## Mixed discovery

One live sealed campaign resolved a central CMS RelVal dataset through
Rucio, listed an EOS Open Data directory with `xrdfs`, and used an
explicit file URL. The explicit URL took precedence over an intentionally
invalid DAS field. Each source produced one unique logical file and one
partition. The Rucio inventory retained its file group and a T1_US_FNAL
replica hint. The three job configs preserved the fixture normalization
denominators 5,000, 7,000 and 9,000. Named reuse returned the same
inventory bytes, and each job's inputs matched its inventory. The
controller recorded a sealed bundle and execution identity. ROOT read
100 events from each resolved file. The two public files also completed
native CMS replays of 5,000 events each. Two empty live catalogue
discoveries stopped without publishing inventories. The mocked
regressions cover larger inventories, refill binding to verified skim
files, and identity changes when discovery inputs change.

## CMS corrections and MET

The expanded paired native fixtures checked supported correctionlib
keys, argument schemas and representative numerical values against
central payloads. Coverage includes UL NanoAOD v9 and v15, Run 3 v12,
and the registered 2024–2026 v15 entries within their documented scope.
Checks exercised data scaling, MC smearing, correlated nominal and
systematic draws seeded by event number and original object index,
selection migration, electron reconstruction and ID weights, and photon
ID and electron-veto weights. Tau checks include genuine, electron-fake
and muon-fake examples, VSjet, VSe and VSmu, and energy-scale propagation
to pT and mass. Native failure fixtures exercised invalid bindings and
strict evaluation policy. The 2026 EGM registration has narrower
coverage. Registration, payload availability and representative
numerical checks are separate from end-to-end campaign validation.

The raw Type-1 PUPPI MET checks compared nominal and varied Cartesian
balance with an independent reference for jet and object recoil. They
used original object momenta, fixed original-order recoil masks, aligned
empty selections, rejected misalignment, and covered jet threshold
migration, stored unclustered vectors and independent nuisance sources.
Object momentum shifts propagate under the same nuisance name.
Recoil masks identify the objects contributing a momentum correction.
Analysis selection masks can migrate under a variation and serve a
different purpose. The analysis must choose jet, object and unclustered
contributions so a given momentum shift is counted once. With raw
reconstruction disabled, the stored-MET delta workflows retain their
existing behavior. The [CMS correction catalog](https://gitlab.cern.ch/bkronhei/RDFAnalyzerCMS/-/blob/rdfanalyzer-v1.1.0/docs/CORRECTION_CATALOG.md)
contains the campaign and prescription details and requires CERN GitLab
read access.

The existing scope limits remain. Run 2 unmatched Rochester muons use
the documented scale-only path, and continuous Run 3 c-tagging SFs are
unavailable. Trigger categories and noncentral efficiency combinations,
analysis-specific AK8 calibration, tagging efficiency maps and recoil
composition remain analysis choices. The qualification found no
release-wide physics prescription requiring a new owner decision.

## Installed, production and documentation checks

- The final paired native build passed 158 CTest entries, including the
  inference, systematic ND histogram and CMS correction fixtures.
  The Python pass recorded 1,912 tests passed, 18 skipped and 329 subtests
  passed. Python code is identical at the final executable revision.
  The relocated Snakemake suite passed 11 tests and two subtests,
  including the native BDT skim and the separate skim-to-refill workflow.
  All five optional Rabbit CPU runtime tests passed.
- An independently configured installed C++ SDK example and the
  installed Python steering route agreed on counts, signed weights and
  histograms for 168 events. An installed native Python environment
  produced the introductory ROOT plot. Native and Python version
  metadata reported 1.1.0.
- The local Snakemake production completed all six stages, with two
  partitions each for signal and background. Direct and merged results
  matched for 22 histograms per sample within `1e-9`, including flows and sumw2.
  Six calibration records per sample matched. A live vanilla HTCondor
  canary completed and matched local contents, flows, sumw2 and
  provenance for 24 histograms. The real public NanoAOD replays recorded
  framework, CMS and calibration identities.
- Combine 11.1.0 and Rabbit CPU regenerated the representative joint
  signal/control-region acceptance fits and plots. With injected
  strength 1.6, Combine returned 1.59968 ± 0.50922 with covariance
  quality 3. Rabbit returned 1.60000 ± 0.50356 with full-rank covariance.
- The SDK, public processing, scheduler, production and fit examples
  use routes unaffected by the final ONNX type guard. Their records
  establish the tested implementation and runtime scope. Earlier
  broad performance campaigns were outside this qualification.
- Core retains the generic interfaces and links from search and task
  navigation for photon, tau, jet, lepton, MET, tagging and trigger
  corrections. CMS owns the campaign recipes, cleaning and standard
  stack. Local Markdown rendering, release-link targets and search
  navigation passed. The local GitHub Pages image could not be
  instantiated on the qualification host. Hosted build and deployment
  verification is part of the owner publication procedure.

The [migration guide](MIGRATION.md) gives the compatibility switches,
output regeneration conditions and native rebuild requirement. Follow
the [owner publication procedure](PUBLICATION.md) with the exact approved
hashes. Ordinary analyst HTTPS access to the locked CMS commit must be
verified after publishing the CMS refs. At qualification, live Core
`dev` was an ancestor of the release, Core `main` had diverged, and
checking live CMS ancestry required CERN GitLab access. Recheck the
current tips before each integration.
