# Compare njet/pt whole-file shard policies from catalogue metadata

Run the policy study with a local catalogue JSON and independent capture profile
JSON. The catalogue records `samples` with `sample`, `era`, `category`,
and `sources` fields. Each source supplies its logical file name as `lfn`.
When known, include `entries`, `bytes`, and `checksum`. Absent metadata stays
unknown. Each explicit profile states its `match` by sample, class or era, its
`support` as `bounded-measurement` or `extrapolation`, and
`startup_seconds` and `capture_ms_per_entry`. Optional
`retained_bytes_per_entry` and `admitted_fraction` enable D output projections.
Exact sample-keyed measurement receipts with a list of support paths
are also accepted.

```bash
python3 examples/persisted-boundaries/partition-set/compare_njetpt_shard_policies.py \
  catalogue.json profiles.json policy-study.json
```

The report covers every configured sample in the input and projects the
65-second target with file caps 4, 8, and 16 or without a file cap. It also
compares a 2 GB input ceiling and an optional 64 MB output ceiling. These
are trial values. A capture estimate charges one observed or explicitly
assumed setup per shard. A slower-worker sensitivity can vary per-entry
cost using `--capture-slowdown`. A source individually over a limit is
reported as a singleton requiring operator review. Production can
retain such a source intact or use the existing explicit range exception.

The harness only reads local metadata. It has no scheduler, capture, or
transfer operation and emits no prepared source IDs or executable plans.
It shares the production packing and incremental carry algorithms but uses
logical file name order. A true prepared inventory may have a different
file order. Fixed-cap-only shard counts are lower bounds, even for a
catalogue with complete membership. Each projected policy carries the
modeled file denominator and a common-cohort pin when hybrid metadata is
partial. Admitted events, persisted bytes and CPU remain independently
qualified quantities.

Where archived successful job CPU and entries are available, add
`--historical-job-timing archived-job-timing.tsv.gz` and
`--historical-startup-seconds SECONDS` for a separate proxy view. The
archive must supply `sample`, `era`, `category`, `entries`, and `cpu_s`
columns. The proxy uses the median rate after subtracting the stated
setup assumption, preferring the same sample and era and falling back
to the same category and era with documented support. These rates
describe archived jobs. They do not qualify current capture and never
predict D payload or admission without a separate measured profile.

The update simulation models a single insertion, removal, replacement,
appending up to three files, and reordering the same metadata. It compares
retaining sealed membership with rerunning cold packing. Recapture of
unchanged neighbors in a genuinely changed shard is ordinary repair.
Repacking an otherwise unaffected old shard is reported separately with the
unnecessary old source byte count. Additions are packed together in new
shards so existing products can remain valid.
