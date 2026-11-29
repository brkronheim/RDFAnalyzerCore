# Persist admitted V+jets joint-response rows

Use Boundary D for repeated projections with a stable source selection and
reconstruction. The product stores admitted physical event keys and ordered
lane, row and component fills with signed weights in a ROOT TTree. Capture
records exact coverage, worker metadata and the observed structural plan.

Start with the [supported workflow and execute preflight](../../docs/PERSISTED_PRODUCTS.md).
The release plans stable whole-file shards. The
[partition-set guide](partition-set/README.md) covers source preparation,
exceptional range capture, admission and ordered replay.

The release reads whole-source products with schema
*rdf-vjet-joint-whole-shard-v1* and prepared-source range products with schema
*rdf-vjet-joint-rows-v2*. It uses accepted index and artifact pins to replay
without live source files. Retain the chosen terminal request, executable
and immutable runtime requirements, final joint bank and replay receipt in
the sealed campaign.

## Valid downstream edits

The projector accepts comma-separated minimum jets, fit-bin grouping, weight multiplier, stored lane selection, and optional event fold. For example `2,1,1,*,3` selects the existing all-lane event holdout `event % 4 == 3`. The default is the original terminal projection. Edit support includes tighter cuts on encoded coordinates, regrouping, selecting existing lanes, and constant weight edits of stored yields. Readback carries the existing nominal, shape and weight lanes without rerunning physics. Use the weight members already stored for new downstream replica prescriptions. Adding a missing member or an unrecorded variable requires fresh work.

A new input, era, range, upstream admission, altered coordinates, active settings, correction, reconstruction implementation, or shifted physical mapping requires a new capture or ordinary NanoAOD execution. Opaque native code is conservatively bound to executable and runtime bytes plus the staged resource set. Keep unrelated plotting and statistical-correlation settings downstream. Template-level iteration remains the shorter path for likelihood-only changes.

## Historical studies

Early copy-per-range capture and single-product workflow demonstrations,
warm worker sequences, shared-graph capture, and the RNTuple comparison
belong to the qualification history. The former study code is available in
Core revision 528df87ef9fd4e3b11d5a783adc7a22657f45ee5 and earlier
qualification pins. Sealed historical campaigns carry their own readers
and restoration inputs. Reproduce those results with the archive runtime.
Use the current prepared-source path to recapture data for a release.

[Historical qualification reports](../../docs/reviews/joint-row-product-20261128/README.md)
