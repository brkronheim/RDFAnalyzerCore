# Native systematic scale fixture

Build with a release SDK matching the ROOT and compiler in the worker environment.

```bash
cmake -S examples/systematic-scale -B /path/to/fixture-build -DCMAKE_PREFIX_PATH=/path/to/installed/sdk -DCMAKE_BUILD_TYPE=Release
cmake --build /path/to/fixture-build
python3 examples/systematic-scale/run_native.py /path/to/fixture-build/rdf-native-systematic-scale /path/to/results --repeats 3
```

Each case is a fresh process. The result directory must be absent before the run. Use `--cores` to bind the nested CPU sets used by the one-, four-, and eight-slot cases. Use `--select` for exact comma-separated names from the Python scenario table. A case records its command, worker config, raw log, result JSON and plan where applicable. Add `--keep-shapes` to retain the actual ROOT outputs.

The fixture has three independent axes. **L** is the number of registered logical labels, including nominal. **P** is the number of unique physical reconstruction and mask chains, including nominal. **O** is the number of independently persisted histogram keys. The generator vector supplies **W = L − P + 1** distinct weight members through one physical producer. W is reported next to P so that expensive kinematic states and cheap weight members have distinct counts. Labels exceeding the used outputs still register and generate their vector members. Additional output keys beyond L deliberately reuse the lane mapping to isolate persistence and action cost.

The systematic manager registers physical shifts for one object column. Typed producers lower to the full per-state reconstruction chain and mask. The actual Analyzer cumulative-mask union keeps events eligible for any recorded state. Each synthetic shift migrates selection relative to nominal. The packed route uses the framework's scalar packet producer and structural BookAction API. Each action gets two input vectors, one containing unique state values and masks and one containing generator weights. It fills an independent signed histogram for each requested lane. The sink's route table also supplies its plan-lane records. Direct sink and packet-access counts are derived from the action signatures and demand. The ordinary route books ROOT Histo1D actions with per-state masks and an explicit scalar extraction for each weight member.

A separate event-by-event reference checks each bin, both flow bins, selected count, signed weight sum, and squared-weight sum exactly. The generator and shape formulas are deterministic fixtures and model no physical uncertainties. The measured counters are independent, opt-in call counts tied to structural producers. The counts require the generator to evaluate once per union-selected entry and each reconstruction and mask to evaluate once per input entry. The fixture has two RDF Count actions in addition to its histogram action or actions. The booking report splits setup, state/label seeding, systematic propagation/filter construction, and sink booking. First-use native packing compilation is in sink booking. The ROOT event-loop measurement includes any deferred RDF expression JIT, such as a large OR of masks. Plan finalization and ROOT serialization are measured separately. All RSS samples are process peak values including any loaded compiler/runtime state.

The synthetic vector costs arithmetic for every replica member. These numbers do not estimate CPU to read an existing NanoAOD branch. It uses fixed histograms and does not simulate the physics CPU cost of jet calibrations or reconstruction.
