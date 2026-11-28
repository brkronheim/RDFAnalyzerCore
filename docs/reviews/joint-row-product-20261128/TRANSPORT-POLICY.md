# Boundary D transport policy

Each accepted partition retains its own scientific artifact. An optional stored ZIP carries the exact row TTree bytes for repeated full remote reads. Its independently pinned transport manifest names the published scientific index, ordered partition IDs, accepted product IDs, row digests and lengths. The extractor checks membership against the pinned index, checks both the outer ZIP and each row stream, and publishes extracted files only after every check succeeds. Prepared-source leases, artifact acceptance, and coverage remain in the existing scientific workflow.

## Measured policy

The same ten real DY row files range from 64,333 to 80,903 bytes, with a size coefficient of variation of 7.3%. Fixed consecutive shard counts fit this fixture. A target-byte policy has no demonstrated benefit here.

| Policy | Physical objects | Prior serial EOS wall through output | Remote opens or downloads | One-shard repair, 10% | Two-shard repair, 20% | Modeled half repair | Use |
|---|---:|---:|---:|---:|---:|---:|---|
| Independent ROOT files | 10 | 16.137 s | 10 | 1.00× | 1.00× | 1.00× | Active and sparse development |
| Stored pairs | 5 | Unmeasured | 5 planned | 1.97× | 2.16× | 1.17–2.10× | Local control |
| Stored groups of five | 2 | 5.601 s | 2 | 4.73× | 5.32× | 1.00–2.15× | Default for repeated full remote scans while recapture remains possible |
| One stored group of ten | 1 | 3.181 s | 1 | 9.26× | 5.32× | 1.88–2.15× | Override for sealed, repeatedly scanned products of the measured size |

The one-shard repair regenerated 152,957 bytes for pairs, 366,913 bytes for fives and 718,343 bytes for tens. The five-member layout preserved the other group's exact bytes. The two observed recaptures in independent five-member groups regenerated both objects. The half-repair ranges enumerate every five-partition subset against the current archive lengths. No repair frequencies or replacement byte sizes are assumed. Single-member ZIP controls incur approximately 0.3% header overhead and have no separate remote timing.

The local pack took 0.008–0.021 s and verified extraction took 0.007–0.015 s. The fives and tens reproduced the archives of the prior [serial EOS experiment](GROUPED-EOS.md) byte-for-byte. The remote wall includes complete-object download, verification, local extraction and projection for grouped rows. Neither random member access nor remote repair time was measured. Local measurements reused accepted recovery indexes and made zero remote requests.

At this size, increasing from five to ten saves 2.42 s on each measured full remote scan and increases isolated repair by 351,430 archive bytes. Use ten when the repeat-read savings exceed the measured cost of those extra bytes and of repacking and publishing them. Clustered changes and changes spread across groups have different write costs. The current fixture supports the table's default and override. It provides no timing guarantee for larger groups.

## Verify or publish an optional transport locally

Use the independently accepted index pin exactly as for ordinary dataset replay. The existing per-partition ROOT artifacts remain the input to packing.

```bash
PYTHONPATH=core/python python3 -m rdfproduction.joint_rows_transport pack \
  "$index" "$new_transport" --index-id "$index_id" \
  --products-root "$products" --members-per-group 5
```

The command prints a separate transport ID. Retain it with the transport metadata. On recapture, pass the previous directory and pin using `--reuse` and `--reuse-id`. Archives that carry the exact same row bytes are verified and linked across local generations. A cross-filesystem placement copies those archives. The new manifest still names the new accepted product IDs. Content-addressed remote placement can preserve unchanged archive objects.

After downloading `transport.json` and the selected SHA-named ZIP files, restore verified row bytes with the original scientific index and both external pins.

```bash
PYTHONPATH=core/python python3 -m rdfproduction.joint_rows_transport extract \
  "$index" "$rows_destination" --index-id "$index_id" \
  --transport "$downloaded_transport" --transport-id "$transport_id"
```

The command prints row paths in canonical projection order. Full-file local verification keeps the optional transport simple. Whole-archive download favors full scans, while a single changed or requested shard favors independent ROOT access.

The offline replay/repair harness is [grouping_policy.py](../../../examples/persisted-boundaries/partition-set/grouping_policy.py). Output manifests and measurements are under `/data/users/bkronhei/rdf-boundary-product-qualification/prepared-source-qualification/transport-policy`. The metrics SHA-256 is `1a77dd347005de269399830f3e0503d8fc6a3f53a5053b5ddde7831c894c8040`.
