# Inspect a score booked by BDTManager

Call `applyBDT(name)` or `applyAllBDTs()` with the usual model config. In a full v3 plan, each physical score producer carries the FastForest backend, CPU provider, float precision, score transform, false-gate sentinel, and content identity of the forest used by its callable. Enable `observationalPlan: full` and set `observationalPlanFile` on the worker.

```sh
python -m rdfplan plan.json --metadata meta.root --models --output nd_histograms_v1/fold_score_
python -m rdfplan plan.json --models --column score_even --model-bundle /path/to/bundle
```

The model loader reads a binary snapshot of the source file once, computes SHA-256 and parses that exact snapshot into an immutable FastForest. The path refers to the file resolved at load time. Removing or replacing it afterward leaves the score and its observed identity intact. The SHA-256, byte count and absolute resolved path are physical booking attributes. A `model.resource.recovery` value of `observed-only` identifies bytes the worker consumed. Supplying a sealed `rdf-run-bundle-v1` to the inspector verifies the bundle and returns its content ID and matching relative paths when the exact bytes are present. This verifies recoverability at inspection time. A campaign archive still needs to retain that bundle.

For scalar features, BDTManager passes one ordered vector to FastForest's named-split parser and to the existing RDataFrame vector packer. Each model record carries the expected feature order and the input positions of the pack and the gate. The inspector follows the score's actual input IDs to the booked pack. An observed scalar pack supplies one physical feature producer per index, including systematic remapping. A caller-supplied input vector or a variable-length concatenation supplies the pack identity only unless its component order can independently be proven. The `flatRows` path references the actual input matrix and configured feature width, with opaque per-row component provenance. A false gate yields -1; the score record describes the booked calculation and does not count event-by-event gate decisions.

For `bdtCombineModels=true`, the grouped score producer carries the resources indexed by actual position in its model array. Each individual projection records the same index used by `scores.at(i)`. The shared feature pack and the two gates remain separate operands. Tracing a single projected output identifies its slot. An aggregate built from both fold outputs can report both resources and both gates.

In the next-major C++ API, `getBDT` returns a shared pointer to a const forest. Helpers consuming a model for evaluation should accept `std::shared_ptr<const fastforest::FastForest>` or a const reference. Mutating a loaded forest would invalidate the claim that it came from the recorded bytes. Legacy native inference routines using other engines or custom lambdas remain opaque unless their own loader and call boundaries provide evidence. This schema currently covers FastForest. ONNX external weights, preprocessing assets and registered SOFIE sessions require separate backend-specific identity handling.

## Raw margin output

`BDTManager::applyBDTWithMargin(modelName, marginColumn)` books an
additional float32 FastForest margin column. It supports scalar inputs and
event-local flat rows and keeps the named probability column available.
One forest evaluation supplies both outputs. A false gate produces
negative infinity for the margin and the existing `-1` for the
probability. Use the first maximum among enabled candidates in canonical
row order to break exact margin ties. Existing `applyBDT` and
`applyAllBDTs` call sites keep their probability outputs.


## Score a pair of exclusive folds

`BDTManager::applyFoldedBDT(output, input, firstModel, secondModel)` takes a
shared row-major float feature column and the names of two configured models
with identical ordered features. Each model's configured `runVar` must be a
Boolean column, and at most one gate can accept each event and systematic
state. A double acceptance is an execution error. With both gates false,
one `-1` sentinel is returned per input row. The output contains the selected
model's probabilities in input order. This API books a single output and
records both models and both gates in the observed graph.
