# RDFAnalyzerCore v1.0.1

This candidate pairs Core with the exact RDFAnalyzerCMS 1.0.1 revision in
`extensions/cms.lock.json`. See [installation](INSTALLATION.md) and
[migration](MIGRATION.md). Native C++ remains the recommended option for
complex production algorithms. Python supports native graph orchestration,
JIT expressions, Numba kernels, and steering compiled analyses.

## Physics correctness

- Ordinary ONNX inference now packs the varied feature inputs before
  evaluation. This affects scores that read shifted columns, including jobs
  whose inference eligibility gate remains nominal.
- Region-bound ND histograms now evaluate varied predicates and fill
  observable-only variations in their own systematic bins. The deterministic
  inference tutorial checks model values, selection migration and sumw2 at
  one and two threads.
- Correctionlib bindings can require explicit systematic categories despite
  payload defaults. Calibrations register resolved paths, SHA-256 identities,
  correction keys and inputs. Merges check identity compatibility.
- `calibrationFailurePolicy` defaults to `error`. Covered Core correction
  lookup failures and invalid fixed-WP efficiency ratios stop the worker.
  Explicit `warn-unity` restores the historical warning and fallback for
  covered failures. The effective policy is in job provenance.
- `genWeightFailurePolicy: error` makes enabled theory families required.
  It rejects missing branches and invalid evaluated members for the
  documented LHE and PS layouts and selected PDF indices. The legacy reader
  remains the default. Generator conventions must come from the sample.

## Author and validate analyses

- A local, credential-free signal example leads from a first ROOT plot to
  custom physics definitions, variations, regions, production and fitting.
  Native C++ has starter projects using the installed Core-only SDK and
  checkout-linked CMS. Python and C++ share the plotting and fit tools.
- The object and correction catalog covers NanoAOD jets, leptons, photons,
  taus, composites, and generator objects. Native CMS recipes cover the
  qualified parts of the Summer22 photon data scale and tau MC TES, selected
  efficiencies, tagging, and MET. Dependencies and exclusions are explicit.
- The tagging tutorial measures a controlled efficiency in native C++,
  exports a correctionlib map, and uses it to calculate tagged and untagged
  weights. Export rejects incompatible pass/fail axes.
- The compiled inference tutorial produces ND histograms, selects the SR
  projection, and renders PNG/PDF with the varied shapes. The documented
  benchmark distinguishes startup, first execution and warm loops.
- The task index, configuration and API references, cookbook, and rendered
  search expose the supported paths and troubleshooting material.

## Production and inference

- Optimized ROOT input caching defaults to enabled where supported. For
  sequential XRootD-adaptor input the compatible shared-transport lookahead
  can prefetch the next remote file. ROOT input-read integrity errors are
  detected before reporting successful completion.
- Production checks known scheduler holds before checking outputs, reads
  multiple metadata counters through one file open, and supports explicitly
  reviewed whole-input exclusions with `rdfproduction prune-inputs`.
  Campaigns should retain the original manifest and verified output index.
- Rabbit's fit-summary reader handles saved per-process shape predictions
  as well as inclusive yields and uncertainties. Existing compatible
  summaries can be read without refitting.
- Both Combine and Rabbit tutorials progress from sample histograms to
  joint SR/CR models with signed event weights, nominal/varied templates
  and expected-data checks. Native CMS exercise includes actual JES and
  pileup variations. Postfit plots can include process contributions and
  a correlated total uncertainty. Matched-likelihood profiles use explicit
  compatibility settings, while native backend defaults remain available.

## Compatibility

There is no change to the declared extension API level. Native binaries
using CMS config structs must be rebuilt. Configurations that request
unavailable CMS tagging or trigger corrections may now fail during setup.
Inspect the migration guidance before combining new and old results.

The standard paired workflow has no qualified photon MC scale/smear
sequence, photon/tau recoil prescription, dedicated Run 2 continuous c-tagging, groomed AK8
JMS/JMR, large-radius tagging SFs, or general trigger-leg OR calculator.
The generic interfaces remain available for analysis-owned prescriptions.

Run 3 continuous c-tagging scale factors are unavailable. Approved fixed-WP
calibrations remain supported. The Run 2 text-factor Rochester helper uses
matched MC spreading when enabled and scale-only unmatched MC.
