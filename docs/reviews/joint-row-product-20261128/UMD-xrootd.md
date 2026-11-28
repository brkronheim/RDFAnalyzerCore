# Rubin Hadoop and XRootD preflight

**Blocked on site access.** The site endpoint answered metadata requests. Native XRootD denied the control file, and WebDAV denied creation of the dedicated qualification directory. The exact payloads and prospective URLs are prepared locally. This run started zero workers and uploaded zero payloads.

## Validated routes and observed behavior

The live CMS SITECONF storage catalog selects `T3_US_UMD` volume `UMD_HADOOP`. The version observed on Rubin had SHA-256 `e1c7c11b3e894b79e96f01fae16ec18fbb5f54cac91c8a74e1f24cb816b131e5`.

| Interface | Configured route | Observed behavior |
|---|---|---|
| Hadoop mount | `/mnt/hadoop/cms/store`, exposed by `/store` | `fuse_dfs` on Rubin. Existing user file had the expected size. Top-level user storage is owned by grid account `bkronhei_g` and is not writable by active Unix account `bkronhei`. |
| XRootD site read | `root://hepcms-se2.umd.edu:1094//store/…` | Site identified itself as `T3_US_UMD`. System client and server reported v5.9.8. GSI authentication completed and native stat returned `[3010] permission denied`. Explicit proxy selection and the TLS variant did not resolve it. |
| WebDAV publication | `davs://hepcms-se2.umd.edu:1094/store/…` | Stat returned 100,663,296 bytes for the control `/store/user/bkronhei/test.root`, matching the mount. Creating the dedicated directory returned HTTP 403. |
| Local control | `/data` on Rubin, ext4 `/dev/mapper/rubin-rubin` | Prior qualification at one, four and eight one-slot workers. |

The CMS proxy was valid and its identity matched the local grid mapping. The diagnostic trace showed the XRootD handshake and GSI exchange followed by the denied stat. This does not identify why the server denied access. The frontend is site-configured, but no data open succeeded and the actual data-serving or redirect hop remains unobserved. A production site daemon or its settings were not modified. The site's [file-transfer guide](https://sites.google.com/umd.edu/umdt3public/user-guide/file-transfer-fromto-the-cluster) describes native XRootD with a CMS proxy and restricts casual Hadoop filesystem mutations. The [site administration guide](https://sites.google.com/umd.edu/umdt3public/admin-guide) explains the separate grid-account ownership. The current catalog is the source for protocol roles.

## Prepared bytes

Preflight plan ID `807fcbfaa749a01e61287fa4325a20c4732d14d238b0905dbb86b0c473b00f28`. Its prospective remote base is

```text
root://hepcms-se2.umd.edu:1094//store/user/bkronhei/rdf-boundary-d-20261128-07976e27-b3a1344b/
```

| Object under that base | Bytes | SHA-256 |
|---|---:|---|
| `DY-07976e27b0bb.root` | 506,177,171 | `07976e27b0bb2d4c5a6af468c83cafbb712e423354057bd4c276a7e42b67a0c1` |
| `rows-5d498ca54009.root` | 656,576 | `5d498ca54009c34ce95cfdb877002ba05bbf93847e6796ce36eca615e36ef851` |
| `evidence-b3a1344bbec0.tar.gz` | 1,008,208 | `a73f827d256f07061c2123eef0aebd05d8bc2dd5539a7ad69bfeac34539316cf` |

The source stays in the verified local prepared store. Preparation checked its existing descriptor lease and range rather than reading the whole file again. The TTree is the byte-identical published row file. The evidence archive carries the hash-pinned product inventory, native metadata and attestation files as a single small object. Reassemble it with the rows at `native/rows.root` and run the ordinary product verifier. The plan records the full local paths and prospective read and stage locators. A locator, remote stat size or filename by itself is not a remote content attestation. The three payloads total 507,841,955 bytes. None was transferred.

## Preflight commands

```bash
P=/data/users/bkronhei/rdf-boundary-product-qualification
D="$P/xrootd"
Q=/tmp/rdfproduct-xrootd/examples/persisted-boundaries/preflight_umd_xrootd.py
ID=807fcbfaa749a01e61287fa4325a20c4732d14d238b0905dbb86b0c473b00f28
/usr/bin/python3 "$P/facility/env.py" python3 "$Q" show-plan --plan "$D/prepared/plan.json" --expect "$ID"
/usr/bin/python3 "$P/facility/env.py" python3 "$Q" preflight --plan "$D/prepared/plan.json" --expect "$ID" --receipt "$D/preflight-recheck.json"
```

`show-plan` is offline. The preflight checks the live mount catalog, local output writability/free space and active CMS proxy, then uses short metadata operations only. Account quota for the intended Hadoop directory is unresolved. A denied XRootD stat stops object checks regardless of WebDAV metadata success. Even successful size checks would require separate byte-identity evidence. The commands offer no worker launch, upload, removal, or high-volume scan.

To resume, UMD needs to provide an approved private staging location with WebDAV publication and native XRootD readback for this CMS identity, or place the exact three pinned objects in a namespace that it can read through native XRootD. Validate a native metadata/read canary in the intended namespace. Hash the staged source once, retain a placement receipt, and compare all product member bytes to the release manifest. Preserve release provenance independently of the storage placement. Use the preflight’s `--staged` option after placement to check the three exact object paths, independently of the control file. With these prerequisites met, run only the matched one-worker probe and use its timing and transfer results for any later concurrency approval.

## Comparison status

| Access | Format and workload | Workers | Wall | CPU | ROOT read bytes | XRootD bytes | Peak RSS | Physics |
|---|---|---:|---:|---:|---:|---|---:|---|
| Rubin local ext4 | NanoAOD TTree fresh | 1 | 13.22 s | 12.96 s | 12,945,174 | — | 819.0 MiB | Exact |
| Rubin local ext4 | Boundary D TTree verified replay | 1 | 1.21 s | 1.05 s | 686,500 | — | 523.3 MiB | Exact |
| UMD Hadoop over XRootD | NanoAOD TTree fresh | 0 | — | — | — | — | — | Access blocked |
| UMD Hadoop over XRootD | Boundary D TTree replay | 0 | — | — | — | — | — | Access blocked |

The comparison oracle remains `Events[0,20000)`, one slot, edit `2,1,1,*,3`, with the pinned 448-event joint bank and its exact histogram axes, cells, signed sums and variances. Keep transport and verification timing separate. The existing product CLI verifies POSIX members. Direct remote replay should stream the pinned TTree through the native projector after separately proving the remote replica's bytes and verifying its sidecars. A benchmark that stages and verifies the product locally first is a separate end-to-end workflow and must charge the transfer. Neither case may silently choose a local fallback.

Once the endpoint works, use the measured ROOT/XrdCl runtime on both arms. Record the native URL and actual XrdCl data server, open and loop elapsed time, payload bytes and read/readv counts, I/O error callbacks, CPU, and RSS. Public XrdCl client monitoring can observe both native TTree paths. An open event alone supplies neither elapsed open time nor transparent retry ancestry. ROOT logical byte counters and client payload counters describe different layers. They leave backend disk throughput and controlled cold-cache behavior unresolved. Start with the same local reference and one paired remote cohort before authoring a concurrency launcher.

## Prepared partition set direction

Keep partition membership independent of physical file grouping. Bind each logical shard to the accepted file content ID, explicit half-open range, tree, upstream resources and D schema, coverage and lane ordering. Reject duplicate or overlapping accepted ranges before publishing an aggregate view. Lease/attempt IDs record execution ancestry and stay outside scientific identity. A canonical sorted membership manifest should give the same set identity for scheduling reorderings. Any science-facing concatenation order must be separately pinned.

Start with independently reusable per-partition logical products. This keeps retries and invalidation narrow. Decide whether to consolidate physical objects only after measuring native opens, metadata pressure and tail behavior. The three-object qualification package is a one-time site test and does not set a production small-file policy.

## Ledger

Core branch `feature/joint-row-xrootd` in `/tmp/rdfproduct-xrootd` starts at `95ac74b96d69ed45625acff37f40e90a70f92f6f`. The V+jets projector stays at `c61f527ba6dd2f9b65ab29a74be61da80227a447` and CMS stays at `fc9996895eea2229e34547f5431f43f6fa54bbc1`. The final Core revision is in the local evidence ledger beside the report. Existing dirty checkouts were preserved.

Focused verification passed 29 tests and 18 subtests, including a mocked native permission denial with successful DAV stat, wrong size and URL checks, exact archive contents, and joint-row integrity tests. Operational measurements here are metadata only. Archived evidence and the prepared payload inventory are under `/data/users/bkronhei/rdf-boundary-product-qualification/xrootd` outside Git. No Condor execution or concurrent storage load was started.

`UMD_XROOTD_QUALIFICATION = BLOCKED_SITE_ACCESS`
