# Same-binary per-sample reader experiment

An exact count isolated 99,532,883 accesses to values owned by 88 `RDefinePerSample` reader bindings on the DY worker. This made a direct-value control possible without changing the analysis graph. The ordinary guarded reader goes through the entry check and invokes the final `Update(slot, entry)` for those calls. That overload is empty for this particular ROOT 6.40.04 producer type. Elsewhere a distinct callback sets its value for a new sample. [Reader-demand evidence](evidence/reader-counts.json) · [Candidate runs and checks](evidence/per-sample.json)

**Engineering decision:** discard the prototype. Skipping the no-op dispatch saved instructions. The repeated whole-worker benefit is under 1%, and adopting this change would add another exact-type specialization and reader owner to an already release-pinned private ABI.

## Qualification

| Worker | Direct reader | Wall | CPU | Pre-loop wall | Loop wall | Loop CPU | Post-loop wall | Peak RSS MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| DY | off | 60.572 | 60.227 | 9.679 | 50.485 | 50.256 | 0.406 | 899.6 |
| DY | on | 60.015 | 59.700 | 9.673 | 49.935 | 49.741 | 0.402 | 902.3 |
| DoubleMuon | off | 17.335 | 17.257 | 1.802 | 15.460 | 15.430 | 0.050 | 632.7 |
| DoubleMuon | on | 17.273 | 17.198 | 1.778 | 15.434 | 15.403 | 0.051 | 632.6 |

Each row summarizes four warmed full processes. All phases/TFile settings, inputs, original callbacks and output actions match the ordinary production control. Each worker uses a single release binary. The construction-time switch `RDF_BENCH_PER_SAMPLE=0/1` chooses the reader. All timed products match the frozen oracle exactly and each worker runs one loop. Across matched CPU 17 DY pairs, whole-CPU changes for the candidate were **+2.78%, -0.09%, -1.66%, -1.83%**; DoubleMuon CPU 19 gave **+0.04%, -0.39%, -0.16%, -0.85%**. A negative change favors the candidate.

During a second control, two workers started together, pinned to CPUs 10 and 12, on separate physical cores of one socket. The candidate and its ordinary control switched CPUs twice. Changes in paired whole-process CPU while using the direct reader were **-0.77%, -1.26%, -0.87%, -0.56%**. The balanced geometric mean change was **-0.87%**. Two additional simultaneous pairs ran the ordinary path in both processes; the CPU 12 to CPU 10 differences were **+0.48%, -0.03%**. This complementary control checks time drift and core placement. Both workers can still compete for shared cache and memory bandwidth. Results include all pairs.

In a separate process-wide `perf stat` comparison on CPU 17, the candidate changed retired user instructions by **-1.14%** and retired user branches by **-1.15%**. The whole-process difference corresponds to 32.0 fewer retired instructions per direct getter when divided by the 99,532,883 measured accesses. This is a differential estimate across processes. The event groups counted at full running time. These are complete worker counts including setup and finalization. A reduction in retired instructions does not by itself measure worker CPU savings.

### Review of the lifetime contract

The prototype uses the existing release-pinned binding point. Only the exact Itanium RTTI template prefix of the final ROOT `RDefinePerSample<F>` is eligible. Unrecognized classes continue through the existing path. The binding owns the original reader and its lightweight replacement. The replacement keeps the result address that ROOT's original reader already obtained for that slot. Each getter returns that address. ROOT retains the producer, its callbacks and its value container. The installed template sizes that container once, then assigns into each slot's element when the sample changes. `InitSlot` and `FinalizeSlot` are empty for this class. The address refers to the stored object itself, including for an object with an internally reallocating buffer. It points to neither a TTree basket nor an element inside a returned vector. Variations return the same per-sample producer. This reasoning is specific to the installed pinned ROOT implementation. The release code acquires no new private ABI contract.

The full-file four-slot control checked 281,121 entries using the same ELF and the prior ordinary reduction-order tolerances. Both arms preserved all 2,982,609 joint fills, the exact set of occupied cells, count banks, axes, CMS-containing structural digest and nine aggregated reconstruction counts. The nominal fit ran 60,846 times in both, with all four slots contributing. Across all products the largest change in signed content was below 2.89×10⁻¹⁵ of the reference bin standard deviation; the maximum relative variance change was 2.54×10⁻¹⁵. Off/on used 95.91/91.01 s CPU, 32.94/32.02 s wall, and peaked at 977.7/984.3 MiB. This single four-slot pair qualifies physics under changing worker assignment; it has insufficient timing repetitions for a speedup claim.

The two-mode single-slot fixture compared exact event IDs, winner vectors and original indices, 318 positive/166 negative weights, three real migrations, all dense and compact endpoints, and the shadowed-input opaque control. Local TFile foreground policy stayed synchronous. [Fixture details and production control methodology](ABLATION.md)

For a fresh checkout, the maintained [benchmark harness](../../../scripts/benchmark_worker.py) accepts repeated `--variant LABEL=EXECUTABLE`, `--events 281121`, `--repeats`, `--phase-probe`, `--cwd` for the analysis bundle and `--check-products`. Launch wrappers that set the switch can use the same underlying worker ELF.

The scratch build and binaries are in `/tmp/rdf-reader-study/persample`. The command `taskset -c 17 python /tmp/rdf-reader-study/ab/run.py wide candidate --candidate /tmp/rdf-reader-study/persample/worker` runs the sequential DY control. Use `double candidate --candidate /tmp/rdf-reader-study/persample/double` on CPU 19 for DoubleMuon. `cross.py` runs the paired two-CPU control, `stat.py` collects the hardware counters and `qual-candidate-imt.py` tests the four-slot case. Environment, input and ELF hashes are archived in the evidence. No candidate reader is enabled or linked in production.
