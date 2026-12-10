# Inspect weighted ROOT shapes

The `rdf-statistical-shape-view-v1` contract gives read-only array views of a
one-dimensional weighted TH1. It uses the ROOT object key, the ordered axis
edges and optional ordered labels, the signed sum of weights and the stored
sum of squared weights. With flows enabled, element 0 is underflow and the
last element is overflow. For N regular bins, there are N+1 edges and N+2
values and stored variances with flows.

```python
from statistical_shapes import ShapeFile

with ShapeFile("shapes.root") as shapes:
    print(shapes.keys())  # Metadata only, sorted.
    h = shapes["Zee_njet2/DYJets"]
    print(h.edges, h.values(flow=True), h.variances(flow=True))
```

The reader decodes only the selected objects. NumPy and Uproot are needed
when using this inspection path. The returned arrays have the numeric dtype
provided by ROOT decoding. They remain valid after the reader closes.
Selecting regular bins returns slices backed by the flow-inclusive arrays.
ROOT decompression and creation of the decoded arrays still allocate memory.

This contract requires stored `fSumw2` and rejects malformed shapes. It
preserves negative contents and bins with zero signed yield and positive
variance. Use an analysis-level qualified reader for provenance, process,
channel, and nuisance interpretation. A ROOT key alone does not establish
these semantics. Existing fit and legacy readers keep their respective
handling of historical unweighted observations.

For native batches, open one `TFile`, retrieve each `TH1`, and use
`GetBinContent(i)` and `GetSumw2()->At(i)` from 0 through N+1. Verify
`GetDimension()==1` and `GetSumw2N()==N+2` before accessing. Read edges with
`GetXaxis()->GetBinLowEdge(i)` from 1 through N+1. Native sparse projection,
reduction, and plot rendering continue to use the existing framework APIs.
