# Verified partition publication

The production API is `rdfproduction.partition_publication.publish_index(store, path, read_artifact, *, fan_in=32, approval=None)`. The current numerical consumer is the qualification worker's single-bin float64 moment product. A call to `read_artifact(row)` retrieves the actual worker bytes for the accepted URI. The bytes must hash to the recorded digest and encode exactly the dispatched attempt, partition, sample, immutable file/tree identity, entry interval and moments. An orphaned, missing or corrupt artifact prevents publication. Adapter-level validation still precedes ledger acceptance.

The small `manifest.json` is the scientific workflow product. Publish it after backend dispatch, then verify it independently with:

```bash
PYTHONPATH=core/python python3 -m rdfproduction verify --output-index /path/to/publication
```

The adjacent `index.sqlite` contains the original and split ranges, all attempts, durable failure reasons, late receipts, one accepted artifact per successful terminal leaf, and the embedded qualification products. Copy both files together. When checking an archive, supply the independently retained index identity to `verify_publication(directory, expected_index_id=...)`. A digest is an integrity identity. The local mutable job database and scheduler service are unnecessary for this verification.

`coverage_summary(store)` distinguishes unresolved work, complete coverage and terminal omissions. Approve partial publication by passing a reason and its exact returned `missing_id` as `approval={"missing_id": ..., "reason": ...}`. The missing-set digest includes the campaign and sealed original plan and every omitted terminal interval. The published original/split/leaf rows enumerate which inputs are present or missing. The verifier reconstructs the original plan digest, checks each child group tiles exactly its parent and each successful leaf has one winning final attempt. Partial releases retain the original scientific scale.

With the standard SQLite CLI, a reviewer can inspect the evidence without loading the whole index. For example:

```sql
SELECT sample,status,count(*) FROM partitions GROUP BY sample,status;
SELECT p.partition_id,p.parent_id,p.file_id,p.start,p.stop,t.number,t.scheduler_id,t.reason,a.artifact_digest
FROM partitions p JOIN attempts t USING(partition_id)
LEFT JOIN accepted a USING(attempt_id) WHERE p.partition_id=:partition_id ORDER BY t.number;
SELECT level,nodes FROM levels ORDER BY level;
```

Within one sample and immutable input, half-open intervals order by entry. Global leaf order is sample, file identity and first entry. A node consumes up to the configured fan-in child digests in this order, records both its ordered input digests and actual aggregates, and its ID binds the child IDs, node height, number of accepted leaves, integer count and the signed first and second moments. SHA-256 identities and integer event counts are exact. Each node uses `math.fsum` for signed weights and sumw2 and the standalone verifier reconstructs every node value exactly for that release order. A second flat sum checks regrouping error against tree depth times one ULP of the sum of absolute leaf contributions, including at strong signed cancellations. Overflow, nonfinite moments and negative variances fail. A different reducer, physical upstream file partitioning or order requires a new receipt and may round differently. A general ROOT histogram merger still must validate and preserve its schema, binning, metadata modes and flows.

A source read transaction gives one coherent ledger snapshot. Publication uses local filesystem SQLite, bounded page caches, disk-backed sorting, cursor iteration, one artifact in memory, and at most one reduction group in Python memory. A controller-local lock serializes publishers for each destination. The exported index copy and accepted payloads commit together. Each reduction level commits independently. Restart rechecks the source ledger digest, reuses committed levels, arbitrates by the same prepared coverage, and revalidates all nodes before atomic durable manifest publication. Index generation and full independent validation both visit the full evidence by design. Indexed lookup after verification needs a primary-key probe. Disk usage is proportional to lineage and stored product bytes. The archived payload copy is appropriate for this bounded qualification format; publishing real ROOT data would require an appropriate immutable artifact store and schema-specific merging.
