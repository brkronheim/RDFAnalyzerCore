# Statistical release and qualification identities

The preflight correction changed two sealed members (`environment/verify.py` and `source.json`). Comparing both original manifests directly gives the following identities. Merely attaching the later CERN receipt changed neither manifest.

| Meaning | Archived field / derivation | Qualified W50 value |
|---|---|---|
| Scientific statistical result | `release.statistics.model_id`, semantic digest of the normalized model | `8260de9ad8c94267501539463981e75f7020b681655ee08cffad29ce70518ae1` for both releases |
| Sealed executable release | v1 `campaign_id`, printed as `release_id`, canonical digest of release, software and content inventory | initial `38a439209206cecc5e7f6ff3e8381826762914f124518bc5c5695574306289bf`; corrected `34fd11951947afc9582d99f12844230639a6ec703b3dc3d21ddeb4289dcafd89` **before** corrected CERN execution |
| Transfer bundle | SHA-256 of actual transfer archive bytes | original full `42800514e0307bbb1f10d1eb89d030e332a773c7f2c471dbfde4cad37414c32c`; incremental retry kit `817eb340381058c595c24e25548245bf68879be235f39d2c13fd45a666083876` requires the original bundle |
| Restoration event evidence | SHA-256 of the returned run archive for one site and requested modes | `6cfaf1630f9dcc087d357435d61629c38f0103f8c96f5d21e2a643670707010f`, lxplus999, replay and rebuild |
| Qualification | Independent verifier's decision for (sealed release, site, returned run evidence) | `RETURNED_FIT_INPUTS_VERIFIED` on Rubin for the corrected release |

The existing format has no independently assigned run UUID or standalone `qualification_id`. Refer to a qualification by the tuple above; use the archived run digest to locate its evidence. An additional site's evidence is a new row in that ledger. Its arrival cannot mutate the scientific result or sealed release. A package digest identifies bytes and does not authenticate the sender.

For the controller work, `campaign_id` on an interval ledger is the caller's pinned scientific execution specification; `plan_digest` pins its actual prepared membership. A run-instance UUID scopes a scheduler invocation. Scheduler IDs and the physical submission instance do not participate in partition identity. Use both the specification and the plan when certifying campaign completeness.
