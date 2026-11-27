# Coverage of the V+jets joint histogram

All **1,777** names where the v1 inspection of `vjet_joint_sumw` stopped have a unique v2 producer binding on the action branch. The two full workers processed the same 281,121 entries of 2022 preEE DY+2 jets in one ROOT event loop with one slot. Both used the same seven direct action inputs and file-list fingerprint. Each sidecar matched exactly one leaf in its own ROOT metadata through the record digest and worker provenance. The configurations and logical job IDs differ. [V1 plan](../observational-plan-20261127/evidence/vjet-plan.json.gz) · [Worker identities and per-name evidence](evidence/coverage.json)

| V2 binding for a v1 boundary | Distinct v1 names | Verified consumer operand positions |
|---|---:|---:|
| Input-schema source | 45 | 2,345 |
| Per-sample configuration constant | 55 | 1,212 |
| Booked Define | 1,677 | 5,689 |
| Ambiguous, unmatched or opaque binding | 0 | 0 |
| **Total** | **1,777** | **9,246** |

The v1 walk visited 4,435 candidate records and classified each boundary as “source or unobserved producer.” For v2, the audit started at action `a2` on branch `b64` and followed its ordered producer IDs through all seven operands. The traversal reached 10,620 distinct sources and producers. Nine inherited row filters contributed 35 additional IDs through their acceptance dependencies. The table counts only dependencies reached from the action’s value inputs.

Matching a name located a candidate. To count it, **every v1 use** also had to match exactly one reachable v2 consumer by operation kind, output name and the complete ordered input list. Its operand at the same zero-based position had to point to that producer ID. For example, the 109 v1 uses of `Jet_pt_corr_nominal` all reached producer `p239` on branch `b7`. Independent walks over the raw records reproduced the booking and producer sets returned by the two inspectors. The ledger includes one witness per name, all use counts and a digest of the 9,246 matched operand positions. [Coverage ledger](evidence/coverage.json)

**Semantic coverage is narrower.** Of the 1,677 matched Defines, 50 carry 56 directly attached `applied` product records. The other 1,627 have structural input and producer evidence. Neither their numerical behavior nor their event-level evaluation frequency follows from those edges. Both workers also record 17 opaque native plugin hooks, including three for response histogram plugins. These hooks are counted separately from the 1,777 historical boundaries. The result applies to this sample, output and booking configuration. [Product and hook counts](evidence/coverage.json)
