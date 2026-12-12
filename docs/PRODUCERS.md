# Authoring a producer, branch, or action

Include `Producer.h` in a native analysis. A producer books the original callable on the analyzer's current RDF node. Its parameter list supplies its value types. The last list in the call supplies the actual argument columns, in order.

```cpp
rdf::DefineProducer(an, "mass2", [](double e, double p) { return e*e - p*p; },
                    {"energy", "momentum"});

// The existing manager determines every physical input tuple.
an.getSystematicManager().registerVariationColumn("energy", "scaleUp", "energy_up");
rdf::DefineProducer(an, "energy2", [](double e) { return e*e; }, {"energy"});
```

Declare input variations **before** booking a producer that depends on them. Here the second call books `energy2` and `energy2_scaleUp`. A weight-only label with unchanged energy uses nominal `energy2` under the existing mapping. The inspector shows which physical input each consuming lane uses. A label alias alone cannot establish the implementation or purity of a callable.

A simple migration replaces `an.Define(name, function, columns)` with `rdf::DefineProducer(an, name, function, columns)`. The optional next argument is a human-readable module name. For a provider already choosing one exact physical state use `rdf::DefineColumnProducer(provider, physicalName, function, physicalInputs)`. The latter invokes a single ordinary RDF Define. To preserve the opt-in evaluation counter on an existing measured kernel use `rdf::DefineMeasuredProducer`. The public systematics-aware API preserves existing-column reuse. A skipped booking contributes no product or model decision on behalf of the previous producer.

### Decisions and resources

A service that has chosen the actual correction can attach its decision to the **same** booking. For example a recipe that intentionally disables its weight can publish the reason where it chooses the unit callable.

```cpp
rdf::ProductDecision decision{rdf::ProductState::Disabled, "lepton SF",
                              "switched off by campaign configuration", {}};
rdf::DefineProduct(an, "lepton_weight", [] { return 1.f; }, {}, decision);
```

An applied correction returning one remains applied. A required resource that could not be acquired has no successful Define to own it. Preserve the missing decision and the actual failure policy at the resource-resolution point. Resource-owning adapters populate their resource fields internally from their actual loader and preprocessing inputs. Keep descriptive text in the module/decision label. The framework owns the reserved `producer.*` attributes. Native implementation type `cpp.callable` describes the booking mechanism. A toolchain and source revision are still needed to reproduce the callable body.

### Branches, cuts and histogram actions

Use `an.Filter("positive", [](double x) { return x > 0; }, {"mass2"})` to apply the existing variation-union selection policy. For independent physical branches, capture the current provider and select a child. The provider stays on the original scope.

```cpp
auto all = an.getDataFrameProvider().captureBranch();
auto selected = all.Filter([](double m2) { return m2 > 0; }, {"mass2"}, "positive");
auto selectedCount = selected.node().Count();   // ordinary lazy ROOT result
auto inclusiveCount = all.node().Count();
```

For ordinary analysis histograms the existing NDHistogramManager remains the managed booking interface. For a custom RDF action helper use `rdf::BookAction` so the action consumes exactly the branch and inputs passed to it. In a sink that owns `helper` and the persistence keys:

```cpp
auto booked = rdf::BookAction<double>(selected, "mass_bank", std::move(helper),
                                      {"mass2"}, { {"output.histogram", key} });
sink.attach(std::move(booked.result));          // sink-specific persistence
// A packed sink can call booked.action.observeLane using its actual routing table.
```

An action handle exposes its branch. Its plan-local machine ID is internal. Capturing a branch takes a lexical snapshot. Restoring it with `provider.restoreBranch(snapshot)` affects new bookings. A detached `BranchHandle::Filter` creates a child only for its own consumers. Calling `branch.node()` gives an ordinary RNode for unrestricted native work. Reimporting an arbitrarily transformed node through `provider.setDataFrame(...)` creates an opaque boundary. Direct raw bookings do not acquire invented structural identity.

### Python stages

The expression API builds an actual typed C++ function in Cling, and calls it with the resolved physical operands. A compiled-call Stage uses its registered symbol and the same native booking-completion function. The plan uses the same structural fields for both frontends.

```python
from rdfdeclarations import Stage

stage = Stage("mass")
stage.define("mass2", "energy*energy - momentum*momentum", ["energy", "momentum"])
stage.define("positive", "mass2 > 0", ["mass2"])
stage.histogram("positive_mass2", "mass2", 10, 0., 100., selection="positive")
analysis.apply(stage)
analysis.run()
```

Set `AnalysisConfig(..., persist_histograms=True, options={"observationalPlan": "full", "observationalPlanFile": "worker.plan.json"})` for an inspectable persisted Python histogram. Set `metaFile` to the ROOT metadata output. The Python histogram key is `python_histograms/positive_mass2`. The same physical filter branch controls its fill and the structural action. Stage's design-time preview and native plan serve different stages of review: only the latter describes an executed worker. Legacy operations can still produce opaque inputs, particularly raw C++ or helpers that manage their own nodes.

### Add a weight-only variation in Python

On MC NanoAOD, this example scales the generator weight by 10% and fills a lepton multiplicity histogram for events with at least two electrons or muons in total. Enable `systematics=True` and `persist_histograms=True` in the analysis configuration. The first stage creates the physical weight column. The second registers it before booking either histogram.

```python
from rdfdeclarations import Stage

weights = Stage("weights")
weights.define("genWeightScaled", "double(genWeight)*1.1", ["genWeight"])
analysis.apply(weights)

leptons = Stage("analyst")
leptons.register_variation("genWeight", "normUp", "genWeightScaled")
leptons.define("electronMuonMultiplicity", "int(nElectron)+int(nMuon)", ["nElectron", "nMuon"])
leptons.define("multicut", "electronMuonMultiplicity >= 2", ["electronMuonMultiplicity"])
for label in ("Nominal", "normUp"):
    leptons.histogram("nlep/" + label, "electronMuonMultiplicity", 10, 0., 10.,
                      selection="multicut", weight="genWeight", variation=label)
analysis.apply(leptons)
analysis.run()
```

With full observation enabled, inspect the shifted histogram using its persisted key. The action consumes `electronMuonMultiplicity` and `genWeightScaled`, and its branch filters on `multicut`.

```sh
python -m rdfplan worker.plan.json --metadata meta.root --output python_histograms/nlep/normUp --label normUp
```

### Inspect a completed run

```sh
python -m rdfplan worker.plan.json --metadata meta.root --output python_histograms/positive_mass2
python -m rdfplan worker.plan.json --column mass2
```

In full v3 plans a supported producer has an ID, owning branch, physical output in `name`, ordered actual `inputs`, corresponding `input_ids`, logical name and systematic label where the existing mapping provides one. Its attributes include `producer.operation`, `producer.implementation`, and the value types `producer.input_type.0`, …, `producer.output_type`. Native parameter types are reported without cv/reference qualifiers. Python reports actual RDF column types. Type spellings can differ across toolchains. JSON preserves the raw fields. Legacy v1/v2 plans remain readable with their original evidence strength. The records digest covers v3 fields and binds them to the ROOT leaf. The full graph stays in the external sidecar.
