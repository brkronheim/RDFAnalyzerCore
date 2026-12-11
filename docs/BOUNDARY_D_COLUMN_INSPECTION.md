# Inspect a Boundary D row window

Use `rdfproduction.joint_rows_inspect.inspect_columns` to read selected native columns
from an accepted whole-dataset index. Supply the independently recorded index ID
from the accepted publication and the directory that contains its product generations.

```python
from rdfproduction.joint_rows_inspect import inspect_columns

window = inspect_columns(
    index_dir,
    accepted_index_id,
    products_root,
    ["run", "luminosityBlock", "event"],
    entry_start=150,
    max_rows=16,
)
event_ids = window.columns["event"]  # NumPy uint64
```

The offset counts stored accepted rows in canonical shard order. The window stops
at the dataset's end when fewer rows remain. The return value includes the accepted
coverage, ordered lane labels, bank schema, total accepted row count and shard-local
spans. Each span carries the shard and product IDs and its offset in the returned
arrays. Whole-shard source ordinals and iteration entries are local to each shard.
An exceptional range shard supports the common columns `run`, `luminosityBlock`,
`event`, `rdfvjet_iteration_entry` and `joint_hist_fills`.

Request `library="ak"` to include `joint_hist_fills` as a jagged Awkward array
with float64 elements. Each row retains the native packed vector and its ordering.
The window bounds the number of projected rows. ROOT baskets may contain additional
rows, and the number of fills varies by event.

```python
packets = inspect_columns(
    index_dir,
    accepted_index_id,
    products_root,
    ["event", "joint_hist_fills"],
    max_rows=16,
    library="ak",
)
```

Uproot and NumPy are needed on the inspection path. Awkward is loaded for
`library="ak"`. The reader verifies the accepted index and coverage, checks the
native TTree types and row counts for the shards intersecting the window, and
validates each inspected shard against its product and payload hashes. Integrity
verification reads the full touched payload files even for narrow windows.
The archived accepted index and all files of the touched products are sufficient.
Use the existing [Boundary D replay](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.0.1/examples/persisted-boundaries/README.md)
for terminal physics projections.
