# Audited native ROOT compatibility

This directory adapts ROOT's `RDefineBase` constructor and
`RColumnRegister::AddDefine`, and adds a private direct-input registry view.
RDefineBase: Copyright (C) 1995-2018, Rene Brun and Fons Rademakers;
authors Enrico Guiraud and Danilo Piparo (CERN).
RColumnRegister: Copyright (C) 1995-2021, Rene Brun and Fons Rademakers.
All rights reserved.
The reader override uses the existing per-slot entry cache in `RDefineBase`.
The supported releases and exact header hashes are in [native_abis.tsv](native_abis.tsv).
Independent source patches are in [patches](patches/README.md).
The adapted portions are under [ROOT's LGPL 2.1 license](https://root.cern/about/license/).
Original sources include ROOT `tree/dataframe/src/RDefineBase.cxx`,
`tree/dataframe/src/RDFColumnRegister.cxx` and `tree/dataframe/inc/ROOT/RDF/RDefineReader.hxx` in the matched release.

[Build selection, runtime behavior and validation](../../docs/ROOT_REGISTRY_OPTIMIZATION.md)
explain the exact-header guards, native executable linkage, rollback and output
evidence. Do not extend the version/header allowlist without reviewing the
matching ROOT source, running upstream regression cases and comparing actual
analysis outputs. No installed ROOT files are edited.

## Counting Define reader calls

Use a separate diagnostic executable for a completed, single-loop native 6.40.04
worker. The ordinary build contains no counter object, TLS access, callback or
environment check. The diagnostic build counts every call through the two
instrumented reader implementations. Its timings include the cost of counting.

```sh
python scripts/build_reader_diagnostic.py --compile-commands "$build/compile_commands.json" \
  --link-command "$worker_link_command" --link-directory "$original_link_directory" \
  --output "$new_directory"
RDF_READER_COUNTS="$new_directory/observed" "$new_directory/worker" "$config"
```

The helper reuses the worker's exact compile and link commands and replaces only
the three adapter objects. Source-tree readers, separate DSOs with unhooked
readers, action-internal accesses to already bound C++ values and file I/O
require other instrumentation. The two TSV files are separate from provenance.
Use a fresh prefix per process and consume the files only after a successful
worker exit with the loop and any graph-building threads joined.

* `*.nodes.tsv` assigns a process-local identity at native Define construction.
  Its name, value type and ROOT variation come from that object. A framework that
  manually books each physical variation as a separate Define can report ROOT
  variation `nominal` on a shifted column. Join the physical name to structural
  producer records only where the mapping is unambiguous; this is a diagnostic
  correlation. Text fields escape backslash, tab, newline and carriage return.
* `*.edges.tsv` counts each reader address, native producer, enclosing producer,
  slot, executing-thread shard and reader implementation. Address tokens are
  valid as grouping keys within this measurement. Separate reader lifetimes can
  reuse an address. Add counts over shards even when scopes migrate between
  threads. The recorder never dereferences a recorded address at exit.
* `parent_id` is the nearest enclosing instrumented Define reader updating its
  value. Zero indicates outside an observed update or an unresolved producer.
  Some calls there come directly from actions or filters. The key contains no
  invented action identity.
* `stamp_hits` counts the actual nonnegative-entry equality test on the slot
  stamp. Subtract it from `calls` to obtain the number of Update paths entered
  by these optimized readers. A per-sample Define's entry Update does nothing.
  Callable execution requires its own counter.
* `same_edge_entry` counts consecutive retrievals with the same entry number
  on that exact edge and thread. Relative entry numbers may recur in other
  graph, file or loop contexts. This metric describes repeated traffic; use the
  stamp result for the reader's cache decision.

Compile the fixture with the patched headers and the same ROOT environment to
check repeated ports, independent actions, signed sums, file transitions and
slot accounting. `patched_headers` is the generated include path in the
adapter compile command.

```sh
g++ -O2 -I"$patched_headers" $(root-config --cflags) \
  core/tests/performance/reader_counts/worker.cc "$new_directory"/*.cc.o \
  $(root-config --libs) -o "$new_directory/fixture"
python core/tests/performance/reader_counts/check.py "$new_directory/fixture" "$new_directory/check"
```
