# Structural analysis plans on real CMS workers

The 2022 preEE DY+2 jets worker can now trace a persisted joint histogram lane through its actual action, branch, row decision, reconstruction and conditional weights to the booked jet calibrations and input tree. The worker produced the same histograms as the preceding implementation. A deliberately colliding packet column produced the same physics as its control and marked all 129 member routes opaque. A reader can reproduce both the positive trace and the conditions under which the software declines to claim one. [Executable consumer qualification](../../../../rdf-plan-vjet/scripts/qualify_joint_plan.py) · [Real V+jets proof](evidence/vjet-proof.json) · [Parity and migrations](evidence/vjet-equivalence.json)

| Full worker | Events | RDF loops / slots | Branches | Producer IDs including input sources | Scoped actions | Packed lanes | Opaque native hooks |
|---|---:|---:|---:|---:|---:|---:|---:|
| DoubleMuon 2016 | 2,315,223 | 1 / 1 | 5 | 68 | 10 | 0 | 3 |
| V+jets DY, 2022 preEE | 281,121 | 1 / 1 | 64 | 15,987 | 3 | 129 | 17 |

The full V+jets plan contains 105 input-schema sources. The joint bank has 95 distinct tuples of observed reconstruction and selection producer IDs. Thirty-five labels use the entire nominal tuple. A shared ID proves an identical physical booking at the referenced port. The actual number of times ROOT invoked a fit remains unmeasured. [Coverage audit](coverage.md) · [Phase and memory measurements](PERFORMANCE.md)

## Reproduce the trace

From the Core feature checkout with its ROOT Python environment:

```sh
export PYTHONPATH="$PWD/core/python:$PWD/scripts:${PYTHONPATH:-}"
e=docs/reviews/structural-plan-20261127/evidence
python -m rdfplan "$e/vjet-plan.json.gz" --metadata "$e/merged.root" --output vjet_joint_sumw --label AbsoluteUp
python -m rdfplan "$e/vjet-plan.json.gz" --lane l114
python -m rdfplan "$e/vjet-plan.json.gz" --producer p3547
python -m rdfplan "$e/vjet-plan.json.gz" --branch b50
python -m rdfplan "$e/vjet-plan.json.gz" --stats
python -m rdfplan "$e/double-plan.json.gz" --metadata "$e/double-meta.root" --output nd_histograms_v1/DimuonMass_ --label Nominal
```

These examples include an actual merged ROOT file, its manifest and indexed metadata, and compressed native sidecars. The release inspector verifies the exact bytes of the native records array and joins the worker fingerprint to a unique leaf. The qualification separately read both bank keys and the persisted systematic-axis schema from ROOT and checked the label at every lane index. The MD5 is an integrity join within these artifacts. Keeping the metadata linked to each contributing worker is necessary when multiple leaves have been added. [User guide](../../OBSERVATIONAL_PLAN.md) · [Merged leaf manifest](evidence/merged.root.merge.json)

## What produced the joint histogram

The stored keys `vjet_joint_sumw` and `vjet_joint_count` both belong to action **a2** on **b64**. The row packet is **p15982** on **b63**. Each lane selects one scalar input from the fit-bin, channel, zero-gate and other ordered packets. Each fit-bin producer below belongs to **b50**, each channel producer to **b61**, and each zero gate to **b62**. Standard weights belong to **b52** and W/zero weights to **b54**.

| Logical label | Lane (zero-based position) | Fit bin → top reconstruction | Channel / zero gate | Standard / W / zero weight IDs |
|---|---|---|---|---|
| Nominal | l1 (0) | p7066 → p3641 | p14417 / p14607 | p12265 / p13777 / p13812 |
| AbsoluteUp (JES) | l2 (1) | p6972 → p3547 | p14323 / p14513 | p12169 / p13777 / p13812 |
| jerUp | l108 (107) | p7064 → p3639 | p14415 / p14605 | p12263 / p13777 / p13812 |
| pileupUp | l114 (113) | p7066 → p3641 | p14417 / p14607 | p12266 / p13761 / p13796 |
| pileupDown | l115 (114) | p7066 → p3641 | p14417 / p14607 | p12267 / p13762 / p13797 |

The arrows abbreviate transitive paths. For example the JES action's fit-bin role uses operand path **[1,1,1]** in the direct action: action **a2** → rows **p15982** → packed fit bins **p15942** → fit bin **p6972**. The fit bin reads **p5134**, which reads reconstruction **p3547**. Its jet-pt operand is **p291** (`Jet_pt_jes_Absolute_up`, branch **b13**). That producer reads nominal calibrated pt **p239** and the shift **p290**. One path from it to the physical tree is **p291 → p239 → p231 → p154 → p151** (`Jet_pt`, **b1**). The recorded `cms.ak4.jes` decision on **p291** names `Summer22_22Sep2023_V4_MC_Regrouped_Absolute_AK4PFPuppi` and the actual payload MD5 `7c1c76a8d63217c457ad0b6b237a1ec2`. The jerUp top fit instead reads **p248**, with `cms.ak4.jer`, its scale factor, resolution and uncertainty identities. The pileup lanes retain nominal **p239** and its nominal JEC/JER decisions. [Five full sets of role paths and attached CMS products](evidence/vjet-proof.json)

The row contains an event-dependent kind. Standard, zero-lepton and W-control rows consume their corresponding weight ports. For these two shape lanes, the W and zero weight ports point to nominal weight producers even though their selected rows can change. A single global “shifted weight” flag would have misrepresented this execution. Nine inherited row filters, including variation-union acceptance, are separate from the selected lane's own selection state. The inspector traverses those gate inputs independently so another lane's union-gate dependencies cannot be reported as this lane's value ancestors.

## Identity and execution

- **Branch ownership.** The native provider's handle holds a real `ROOT::RDF::RNode`, its provider and a snapshot of its lexical column bindings. A successful supported Define or Redefine binds a fresh producer ID to the new physical output in that scope. Filter creates a child with an explicit predicate producer. Continuing two saved scopes that both define a column named `x` creates distinct bindings. Restore reinstalls the exact RDF node. Aliases resolve to their canonical target at the consuming scope, including after a descendant Redefine. An input schema can establish a root source on a pristine DataManager. [Provider API](../../../core/interface/api/IDataFrameProvider.h) · [Native recorder](../../../core/src/ObservationPlan.cc)
- **Ancestry.** At booking, the provider resolves the same ordered operands used for the RDF call in the current scope. The recorder writes IDs immediately. A caller can look up an output by its human-readable writer key or select a column by name. All subsequent v2 ancestry edges use IDs. This permits shadowing, branch filters and multiple consumers without implying two separately booked callables compute equivalent values. Metadata for multi-column conversions is published alongside their RDF definitions. Failure restores the previous node for groups previously built transactionally. [Booking scope helper](../../../core/interface/detail/BookColumns.h)
- **Raw compatibility.** A raw node returned via the public setter starts an opaque scope with no invented parent. Pre-plan mutation, unsupported providers, compatibility actions without the actual handle, and unobserved expression operands retain appropriately weaker evidence. A captured handle is a capability to book from that exact node. Merely holding the provider does not prove where a raw caller booked an action. The low-level typed booking adapter remains a contract for audited framework code, and native lambdas can still read captured state. [Negative native tests](../../../core/tests/cpp/testSystematicPropagation.cc)
- **Packed execution.** V+jets `src/JointPacketLayout.h` defines the ordered ports used by the actual RDF bookings and the row-kind selector used by the emitter. Observation walks the same port positions and lane index through those producers. The direct sink and aggregate-fill sink have different physical paths. The aggregate adds its actual fill-vector input as a path prefix. Compact rows derive the W component from their selected row; dense rows read a separate W-row operand. Only the latter exposes that port. The scalar packet index contract is checked at construction. A pre-existing packet name, collection concatenation, or an unaudited deferred route leaves member ownership opaque. There is no per-entry trace callback, event logging or change in variation scheduling.
- **CMS ownership.** Core's generic corrections, energy, weight and tagging managers and the CMS jet, veto and Rochester paths now publish through scoped provider bookings. Existing recipe decisions attach to the producer bound at that decision. The CMS extension owns the payload semantics. A missing required product can have a decision with no product ID; the inspector can report that decision without inventing a column. This work did not add model-byte or normalization-denominator receipts.
- **Format and compatibility.** V2 stores branches, producers, actions and lanes as records keyed by plan-local `b`, `p`, `a` and `l` IDs; ordered inputs, parent branches and role paths are references. The complete records array remains covered by the existing per-leaf digest. The reader dispatches v1 plans to the earlier name/order-based inspection and explicitly describes that weaker evidence. Repeated identical booking sequences can produce identical records. Numeric IDs are scoped to one plan and have no cross-version meaning. [Reader](../../../core/python/rdfplan_structural.py) · [Legacy and v2 entry point](../../../core/python/rdfplan.py)

## Physics and coverage qualification

The real V+jets checks covered 2,580 dense and 2,451 compact role endpoints for 129 labels, exercising both aggregate-fill and direct actions. A controlled skim of 2,400 DY input entries preserved 484 candidate-event IDs before union acceptance and 181 afterward. Two events crossed the JES acceptance and one crossed the JER acceptance. The old and new workers agreed on the full winner vectors, including four original jet indices across three reconstruction families in three systematic states. The selected events included 318 positive and 166 negative generator weights. A separate 500-event input purposely supplied a pre-existing packet. Every lane reported unknown member ownership and the histograms matched. Native tests also check exact cancellation with a nonzero variance, selection migration, flows, repeated names and raw branches. [Consumer qualification receipt](evidence/vjet-equivalence.json) · [Primitive packet comparisons](evidence/vjet-packet-cells.json) · [Native histogram tests](../../../core/tests/cpp/testNDHistogramManager.cc)

All **1,777** previously unresolved joint-bank names have structurally identified inputs on this real worker. There are **zero** name-inferred ancestry edges in the v2 joint-bank walk. Seventeen worker-level opaque plugin-hook records remain. Unobserved native bodies can still access captured state. The 1,777 figure measures the earlier output-specific boundary population. The TnP and other custom actions can own exact transport even when their internal lane layout is unavailable. [Independent 9,246-operand audit](coverage.md)

For DoubleMuon, key `nd_histograms_v1/DimuonMass_` is **a1/b5**. Its first actual operand is **p53**, which consumes **p29** (DimuonMass), which consumes **p25** (goodMuons), including tree input **p19** (Muon_pt). The worker used one RDF loop, all ten actions had structural ownership, and the golden ROOT products matched. Generic ND axis requests remain qualified as pretransport candidates. The action's real transport IDs are authoritative when a helper column already exists. [Actual DoubleMuon graph and leaf](evidence/double-proof.json)

## Decision for the next pass

Keep full capture opt-in. The immediate next project is a sampling-free evaluation-count experiment on one expensive booked top fit, with per-slot counters enabled only for validation. Compare observed invocations across the 35 nominal-sharing labels and across a migrating JES shape on both ordinary and packed outputs. The next eligible optimization would need a supported pure producer contract, explicit row demand, and a value/variance and winner oracle across nominal, weights and shapes. A structural ID by itself proves neither purity nor cost. Leave general CSE, filter motion and persistence policy outside that experiment.

See [worker performance](PERFORMANCE.md), [file-read investigation and local guard](LOCAL-IO.md), and [source/test ledger](GIT.md).
