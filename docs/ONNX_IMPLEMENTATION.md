# ONNX model inference

> **See Also**: 
> - [Getting Started Guide](GETTING_STARTED.md)
> - [ONNX Configuration Reference](CONFIG_REFERENCE.md#onnx-manager-configuration)
> - [Using ONNX in Analyses](ANALYSIS_GUIDE.md#using-onnx-models-recommended)
> - [ONNX API Reference](API_REFERENCE.md#onnxmanager)
> - [Multi-Output Model Support](ONNX_MULTI_OUTPUT.md)

## Choose a model execution route

Start with the [compiled ONNX tutorial](tutorials/NATIVE_INFERENCE.md). Use
`OnnxManager` for ONNX Runtime loading, [SOFIE](SOFIE_IMPLEMENTATION.md) for
compatible models compiled into a C++ session and
[BDTManager](API_REFERENCE.md#bdtmanager) for supported TMVA XML forests.
Choose the format before building your worker. CPU ONNX Runtime is included
with the qualified Core SDK. GPU use needs a compatible runtime build,
provider libraries and a requested device. Validate that the requested
provider is available on the worker.

A native ONNX graph reuses each loaded session for its booked model. Keep
feature definitions and any analysis-owned buffers valid for the duration
of the event loop. Graph instances share the immutable model. Event/slot
scratch storage belongs to the evaluator. Avoid a mutable global buffer in
custom preprocessing. Confirm one-thread and multi-thread outputs agree
before deploying a new model.

## Configuration Format

Create a configuration file (e.g., `cfg/onnx_models.yaml`):
```yaml
- file: path/to/model.onnx
  name: model_output
  inputVariables: var1,var2,var3
  runVar: should_run
  useCuda: false
```

Add to main config:
```yaml
onnxConfig: cfg/onnx_models.yaml
```

Optional CUDA settings for models built with ONNX Runtime CUDA support:
```yaml
useCuda: true
cudaDeviceId: 0
```

### Same-event systematic inference

ONNX batches by default when registered variations affect the model's
inputs or run gate, its input and output tensors have a dynamic leading
batch axis, and each output tensor has one scalar per row. The framework
zero-pads each input row as needed, batches enabled rows from one event,
and projects the scores into the same nominal and varied columns. Rows
with bitwise identical packed inputs share one score. Variations that
affect only event weights do not add inference rows. A false gate yields
`-1.0f` and a batch with no enabled rows skips the model call.

Compatible dimensions describe which rows fit in a tensor. They cannot
establish that inference is independent across rows. For example, a model
that normalizes along the leading axis can give different scores when
another variation enters the batch. Compare the same events and registered
variations in both modes, including migration across the run gate. When
using `selectionMaskColumn`, fold the equivalent selection into the run
gate for the independent comparison. Include each model input, such as
a float mask tensor, in the configured input order.

Set `systematicBundle: off` for an export whose predictions depend on which
other rows are in its batch, or to compare against ordinary inference.
The default also uses ordinary inference for fixed batch sizes and for
outputs with multiple values per row. Register shifted features and gates
before applying the model on either path.

Set `systematicBundle: auto` or `required` to request the fixed-batch bundle
layout explicitly for a model that yields one scalar per row. The active
rows must fit its fixed batch dimension. The manager zero-fills unused
batch slots and projects one scalar per variation. `required` reports an
error for unsupported output layouts. With bundling enabled, an optional
`selectionMaskColumn` is combined with `runVar` for each variation.

### Input Padding for Fixed-Size Models

ONNX models with fixed-size inputs (e.g., transformer attention mechanisms) now support automatic zero-padding. This is particularly useful for models that require a specific input size but process variable-length sequences.

**Configuration**:

Add `paddingSize` parameter to your model configuration:

```yaml
# onnx_models.yaml
- file: transformer.onnx
  name: ParT
  inputVariables: pt,eta,phi
  paddingSize: 128
```

**Behavior**:
- Input vectors shorter than `paddingSize` are zero-padded to the specified size
- Input vectors longer than the model's expected packed input size are rejected with a runtime error
- Omitting `paddingSize` preserves existing behavior for fixed known shapes, but dynamic dimensions still require `paddingSize` or explicit `inputShapes`

**Example**:

```cpp
// Configuration: paddingSize=128
// Input: RVec<float>{1.0, 2.0, 3.0}  (size 3)
// After padding: RVec<float>{1.0, 2.0, 3.0, 0.0, 0.0, ..., 0.0}  (size 128)

// Input: RVec<float>{...300 elements...}  (size 300)
// Rejected because the input exceeds the configured tensor size.
```

This feature enables the use of transformer-based models (ParticleNet, ParT, etc.) that require fixed-size attention masks and positional encodings.

## Input contracts and production assets

For a single input tensor, pack the configured scalar and/or vector feature
columns in the order expected by the exporter. For multiple input tensors,
set one column per input, in model input order. The manager packs features
as float32 and validates that the declared input and output tensors both
use float32 at model load.
Inspect tensor ranks and shapes from the actual model. `inputShapes` provides
one shape per input separated by semicolons, with dimensions joined by `x`.
Leading batch dimensions can be resolved for the supported event and
systematic bundle modes. Define non-batch dimensions explicitly if metadata
cannot resolve them. Padding is trailing zero-fill. Check the required
feature preprocessing, normalization, masks, truncation and tensor ordering
in the analysis. The manager does not infer them from feature names.

Use the `runVar` boolean to skip inference using the native model sentinel.
Apply the same eligibility predicate where you fill a score. The model and
gate participate in the systematic graph. Register calibrated inputs before
defining features and calling `applyModel`. Separate model outputs become
separate columns. The ordinary path can expose a fixed-width output as an
`RVec<float>`. The bundled systematic path requires scalar outputs per row.

Version or checksum the model, any external data, and preprocessing
parameters with the analysis. Stage the YAML and assets in the
[run bundle](RUN_BUNDLES.md) using worker-relative paths. Record the model
hash and feature version explicitly or include them in the sealed bundle.
The calibration asset registry is for corrections. Validate inference on
known rows with independently expected scores, including shifted features
and rows that fail `runVar`.

## Usage Example

### Single Output Model
```cpp
// Create and configure OnnxManager
auto onnxManager = std::make_unique<OnnxManager>(*configProvider);
ManagerContext ctx{*configProvider, *dataManager, *systematicManager, *logger, *skimSink, *metaSink};
onnxManager->setContext(ctx);

// Define input features first
dataManager->Define("pt", ...);
dataManager->Define("eta", ...);

// Then apply models
onnxManager->applyAllModels();

// Access results in dataframe
auto df = dataManager->getDataFrame();
auto predictions = df.Take<float>("model_output");
```

### Multi-Output Model (ParticleTransformer Style)
```cpp
// Define inputs
dataManager->Define("jet_pt", ...);
dataManager->Define("jet_eta", ...);
dataManager->Define("jet_phi", ...);

// Apply multi-output model
onnxManager->applyModel("particle_transformer");

// Access individual outputs
auto df = dataManager->getDataFrame();
auto output0 = df.Take<float>("particle_transformer_output0");  // First output
auto output1 = df.Take<float>("particle_transformer_output1");  // Second output
auto output2 = df.Take<float>("particle_transformer_output2");  // Third output
```

## Testing Notes

### Build Requirements
- ROOT 6.30.02 or later
- CMake 3.19.0 or later
- C++17 compatible compiler
- Internet connection during build (to download ONNX Runtime)

### Running Tests
The implementation includes comprehensive unit tests that can be run with:
```bash
source env.sh
source build.sh
cd build
ctest -R OnnxManagerTest
```

**Note**: Tests require a ROOT environment with CVMFS or local ROOT installation.

## Design Decisions

1. **Binary Distribution**: ONNX Runtime is downloaded as pre-built binaries rather than built from source to:
   - Avoid long build times
   - Reduce build complexity
   - Ensure consistent behavior across platforms
   - Follow the problem statement requirement

2. **Conditional Execution**: Like BDTManager, models return -1.0 when runVar is false to:
   - Skip expensive inference when not needed
   - Maintain compatibility with existing analysis patterns
   - Enable clear identification of skipped events

3. **Code Structure**: Follows BDTManager patterns to:
   - Maintain consistency across the codebase
   - Leverage existing NamedObjectManager infrastructure
   - Make the API familiar to existing users

4. **Thread Safety**: Configured with single-threaded ONNX inference per event to:
   - Allow ROOT's ImplicitMT to handle parallelism at the event level
   - Avoid thread contention within ONNX Runtime
   - Maintain consistent behavior with other managers

5. **Deferred Execution**: Models are loaded during construction but NOT applied automatically to:
   - Allow users to define all required input features first
   - Prevent errors from missing DataFrame columns
   - Give users full control over when inference happens
   - Support complex analysis workflows with dependencies

6. **Multiple Outputs**: Full support for models with multiple output tensors to:
   - Enable ParticleTransformer-style models with bootstrapped outputs
   - Support ensemble models that return multiple predictions
   - Create individual DataFrame columns for each output for easy access

## Security Considerations

- ONNX Runtime binaries come from Microsoft's GitHub releases or its Linux CPU and CUDA NuGet packages
- Version is pinned to 1.20.0 for reproducibility
- CMake verifies download success before proceeding
- No external code execution during model loading (only model inference)

## Future Enhancements

Potential improvements for future work:
1. Support for multiple output tensors from models - **Implemented** ✅
2. Support for variable-shaped inputs (dynamic batch sizes, ragged arrays)
3. Batch inference for improved performance
4. Model caching for faster repeated evaluations
5. Support for different ONNX Runtime execution providers (CPU, CUDA, TensorRT)
6. Model quantization support
7. Integration with ONNX Model Zoo

## Compatibility

- **Platform Support**: Linux (x64, aarch64), macOS (x64, arm64)
- **ONNX opsets**: Supported operators and opsets are determined by the linked ONNX Runtime and execution provider. Verify your actual model.
- **Model Types**: Linear models, tree ensembles, neural networks, transformers, etc.
- **Export sources**: Use a supported ONNX export with the required operators, tensor shapes and types.
- **Multiple Outputs**: Fully supported (e.g., ParticleTransformer with bootstrapped models)

## Limitations

1. **Float Input**: Input features are converted to float32
2. **Fixed Shape Input**: Dynamic or omitted ONNX input dimensions require either `paddingSize` or explicit `inputShapes` to resolve; otherwise model loading can fail
3. **CPU by Default**: ONNX Runtime uses CPU inference unless built with `ONNXRUNTIME_USE_CUDA=ON` and the model is configured with `useCuda=true`
4. **Output widths**: The ordinary path supports scalar or fixed-width vector outputs. The bundled path needs scalar outputs. Inspect the resolved dimensions and column types before defining consumers.

## References

- [ONNX Runtime Documentation](https://onnxruntime.ai/docs/)
- [ONNX Format Specification](https://onnx.ai/)
- [ROOT RDataFrame Guide](https://root.cern/doc/master/classROOT_1_1RDataFrame.html)
