# RDFAnalyzerCore v1.2.0 compatibility

The exact candidate test inventory belongs to the release qualification receipt. The [historical runtime report](QUALIFICATION.md) identifies the binaries used in the earlier production campaigns.

| Component | Version or contract | Scope |
| --- | --- | --- |
| RDFAnalyzerCore | v1.2.0 | Core-only CPU configurations with and without the optional adaptor |
| RDFAnalyzerCMS | Independently versioned 1.1.0 companion, lock `00409759f0f7f901f5a4dd18734c2ddcfdd80b69` | Exact source pair built and passed the CPU regression inventory |
| Extension API | 1 | Manifest and source integration contract. Rebuild native plugins and extensions. |
| Native C++ | EL9 x86-64, GCC 11.5.0, ROOT 6.40.04 C++17, Boost 1.88 | Installed core-only SDK |
| Python | 3.12.11, `cpython-312-x86_64-linux-gnu`; Numba 0.68.1 / llvmlite 0.50.0 | Matching ROOT and native binding; optional Numba authoring |
| XrdAdaptor | Optional, XrdCl 5.7.2 | Unit coverage in enabled configuration. Earlier exact development runtime qualified serial WAN production and controlled serial/IMT fixtures. |
| CPU inference | FastForest and ONNX Runtime 1.24.1 | Native and installed regression scope |
| GPU inference | CUDA / ONNX CUDA | Outside this release matrix |
| Combine / Rabbit | Separately provisioned runtime components | See release receipt for exercised tests and optional skips |

## CMS source and API

Public Core v1.1.0 already carried the same companion revision at API level 1. The available CMS 1.1.0 preparation source is `3f4712aea1bb43844d0c7131337a6eeae563594d`. Historical Core/CMS builds and campaign checks used that distinct revision. The local CMS repository has the older annotated `rdfanalyzer-v1.0.0` tag at `1ec1a22a8f42ddd49fd7e27bb46a328d95d8bb51`. Its release branch has later tagging, object correction, PUPPI propagation and campaign coverage work and declares version 1.1.0. The local CMS checkout now contains the exact locked commit, and its local `v1.1.0` tag resolves to that revision. Verify installation access from an ordinary analyst CERN GitLab session when publishing.

Core retains API level 1. The defined contract integrates source using the manifest and configure hooks. `DataManager`, `RDFXrdFile`, and `LoadedBDT` changed layout. The added optional systematic manager hooks also change its virtual table. Core archives are static and the adaptor and Python module have their existing component names. The compatibility policy requires downstream rebuilding and carries no cross-release native binary guarantee. There is no independent Core ABI SONAME series to bump.

The lock stays fixed and no new CMS source version is proposed. A native rebuild alone does not call for a CMS increment. The paired build ran the configured Run 2 and Run 3 native correction, MET, NanoAOD compatibility and Python authoring fixtures. See the [exact-pair regression result](QUALIFICATION.md#exact-cms-pair-regression) for the test environment and scope. The historical [capability inventory](../development-baseline/CMS_CAPABILITIES.md) describes the locally inspected revision. Some electron and muon data paths required legacy nominal definitions, and the available CMS tests did not qualify strict propagation for every object path. [CMS extension integration](../../CMS_EXTENSION.md)
