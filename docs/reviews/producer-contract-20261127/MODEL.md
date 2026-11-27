# Qualified inference output

The managed FastForest path reproduced both trained jet-assignment folds on the frozen CMS Analysis Grand Challenge 20-feature corpus. The same worker source and inputs ran with baseline Core `5081fc450f`, the v3 individual bookings, and the v3 two-model booking. Each arm ran one RDF loop. The sample contains 47,004 candidate rows from the archived reference matrices. Multiple candidates can come from one event. The fold tag in this replay comes from the reference shard.

| Fold model | Rows evaluated | Model SHA-256 | Packed score projection |
|---|---:|---|---|
| Even-trained | 21,876 | `f640a2d214c78b8b3ea6e91a9260a6be1ada81b1e91fa6650b6ec266fdea2fe8` | `p28` |
| Odd-trained | 25,128 | `06c15c1adeea4278bf63799bf1794f888ca02363aa24fda70067f1b1abffe577` | `p27` |

The three arms produced identical selected scores, both per-fold scores, fold tags and stored references, including every **−1** disabled-fold result. The largest absolute difference to the supplied XGBoost predictions was 5.96 × 10⁻⁸. The persisted THn axes, stored cells, error squares, flow cells and ROOT statistics matched exactly. The sum of the contents and the sum of the cell variances were each 47,004.

The bound v3 query for `nd_histograms_v1/fold_score_` reaches action `a1`, the two projected scores, the paired producer `p26` on `b1`, each fold's gate and the actual common feature pack `p24`. Positions 0–19 resolve to the physical `f0` through `f19` source columns (`p4` through `p23`). Querying `score_even` alone reaches only the even-trained resource. The corpus begins at prepared feature rows, so upstream jet construction and preprocessing are outside this proof. The legacy v2 query carries no bound model identity. Both observed model SHA-256 values matched complete verified copies in bundle `b7f6338d2131746322dcc148ae719b4043a13e98d272397d50fe45bcf70465f1`.

The receipt includes input and executable digests, worker settings, per-arm parity and the two v3 model traces. The committed ROOT leaf and sidecar suffice to repeat the persisted-output trace. For an additional recovery check, pass `--model-bundle` pointing at the matching sealed bundle.

```sh
export PYTHONPATH="$PWD/core/python${PYTHONPATH:+:$PYTHONPATH}"
proof=docs/reviews/producer-contract-20261127/evidence
gzip -dc "$proof/agc-model-plan.json.gz" > /tmp/agc-model-plan.json
python -m rdfplan /tmp/agc-model-plan.json --metadata "$proof/agc-model-meta.root" \
    --models --output nd_histograms_v1/fold_score_
```

[Worker receipt](evidence/agc-models.json) · [Model producer author guide](../../BDT_PROVENANCE.md)

