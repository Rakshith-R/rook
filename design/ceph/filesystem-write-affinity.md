---
title: filesystem-write-affinity
target-version: release-1.22
---

# Write Affinity for CephFilesystem Data Pools

Target version: 1.22

## Summary

Allow `replicated.writeAffinity` on the `dataPools` of a `CephFilesystem`. The field, the generated CRUSH rule
and the reconcile logic are the ones of [Write Affinity for Replicated Pools](pool-write-affinity.md); this
document only covers what is specific to CephFS.

A filesystem gets one data pool per zone, each with its primaries in that zone. A StorageClass (or a
`CephFilesystemSubVolumeGroup`) per zone points at the matching data pool, so file data written by clients in a
zone goes to an OSD in the same zone and is replicated from there.

```yaml
apiVersion: ceph.rook.io/v1
kind: CephFilesystem
metadata:
  name: myfs
  namespace: rook-ceph
spec:
  metadataPool:
    failureDomain: zone
    replicated:
      size: 3
  dataPools:
    - name: default
      failureDomain: zone
      replicated:
        size: 3
    - name: zone-a
      failureDomain: zone
      replicated:
        size: 3
        writeAffinity:
          failureDomains: [zone-a, zone-b, zone-c]
    - name: zone-b
      failureDomain: zone
      replicated:
        size: 3
        writeAffinity:
          failureDomains: [zone-b, zone-c, zone-a]
  metadataServer:
    activeCount: 1
    activeStandby: true
```

## Motivation

The motivation of the block pool design applies to CephFS unchanged: in a cluster spread over zones, every
write is sent to the primary OSD of its PG, which is in a random zone, and then replicated. Pinning the primary
to the client's zone removes one cross-zone round trip from every write. Read affinity only helps reads.

CephFS already supports several data pools per filesystem and selecting the pool per subvolume, so the per-zone
pool layout of the block design maps directly onto it.

### Goals

- Accept `writeAffinity` on any entry of `CephFilesystem.spec.dataPools`, with the same validation, CRUSH rule,
  `enableCrushUpdates` gating, rule cleanup and stretch cluster behavior as `CephBlockPool`.
- Report a `CrushRuleNotUpdated` warning event on the `CephFilesystem` when a data pool does not use the rule of
  its `writeAffinity` setting because `enableCrushUpdates` is not set.
- Document how to consume the pools with ceph-csi.

### Non-goals

- `writeAffinity` on the metadata pool. The MDS is the only client of the metadata pool, and the active MDS is
  not pinned to a zone, so there is no zone to pin the primaries to. It stays rejected.
- `writeAffinity` on `CephObjectStore`, `CephObjectZone` and the built-in pools. Unchanged, still rejected.
- Topology-based pool selection for CephFS volumes. ceph-csi rejects `topologyConstrainedPools` for CephFS
  ("topology based provisioning is not supported for CephFS backed volumes"); adding it is a ceph-csi change.
- A per data pool `primaryFailureDomain` in the `CephFilesystem` status. It can be added later under
  `status.info` if needed.

## Proposal

### API

No new field. `writeAffinity` is part of `ReplicatedSpec`, which is already embedded in every
`CephFilesystem.dataPools` entry, so the CRD schema already contains it. Only the godoc changes from "Only
supported for CephBlockPool" to "Only supported for CephBlockPool and CephFilesystem data pools", and the CRDs
are regenerated.

### Validation

`validateFilesystem` validates data pools with a new `cephpool.ValidateFilesystemDataPoolSpec`, which runs the
full pool validation including `validateWriteAffinity`. The metadata pool keeps `cephpool.ValidatePoolSpec`,
which still rejects `writeAffinity`; its error becomes "writeAffinity is only supported for CephBlockPool and
CephFilesystem data pools". The object store keeps `ValidatePoolSpec` too.

All write affinity rules of the block design apply per data pool: `failureDomain` is required, `size` must be
the number of entries times `replicasPerFailureDomain`, entries must exist, be unique, have the pool failure
domain type, hold enough sub failure domains and not share OSDs, and `parameters` must not set `size` or
`crush_rule`. In a stretch cluster the entries must span both data zones. A data pool whose generated name is a
built-in pool name (possible with `preservePoolNames`) rejects `writeAffinity`, as a `CephBlockPool` does.

### Operator changes

None in the pool code. `createOrUpdatePools` and `doFilesystemCreate` already create data pools with
`cephclient.CreatePool`, which builds the `<pool>_wa_<hash>` rule, switches existing pools only when
`enableCrushUpdates` is set, orders the rule and size changes, reverts to the plain rule when `writeAffinity` is
removed, and deletes the write affinity rule when the pool moves off it. `DeletePool`, used by
`RemoveFilesystem`, already deletes the pool's crush rule. When a new filesystem reuses an existing data pool,
`doFilesystemCreate` still calls `CreatePool` for it if it sets `writeAffinity` or still uses a write affinity
rule, so the rule is applied or reverted.

The data pool name is `<fs>-<name>`, `<fs>-data<i>` for unnamed pools, or `<name>` with `preservePoolNames`.
Rule names are derived from the pool name, so they stay unique per pool.

The block pool helper `writeAffinityCrushRuleMismatch` is exported as `cephpool.WriteAffinityCrushRuleMismatch`.
After the filesystem is reconciled, the CephFilesystem controller calls it for every data pool, using the
generated data pool names, and emits a `CrushRuleNotUpdated` warning event on the `CephFilesystem` for each
mismatch, the same event the CephBlockPool controller emits.

### Consuming the pools

Each per-zone data pool is selected explicitly, either:

- with one StorageClass per zone that sets `pool: myfs-zone-a`, or
- with one `CephFilesystemSubVolumeGroup` per zone that sets `dataPoolName: myfs-zone-a`, and a StorageClass
  per group.

Workloads must run in the zone of their pool to benefit, for example with a node affinity on the zone label.
CephFS PVs carry no node affinity, so a pod moved to another zone keeps working, only without the write
locality. This is the opposite trade-off of the RBD topology StorageClass, where pods stay in their zone.

### Default data pool

The first entry of `dataPools` is the default data pool of the filesystem. CephFS stores the backtrace of every
file in the default data pool, whatever the file layout says; the MDS writes it. A write affinity default pool
therefore pins backtrace writes of all files to one zone. The documentation recommends a plain replicated
default data pool, as the CephFS documentation already recommends a small replicated default pool, and write
affinity only on the additional data pools. This is a recommendation, not a validation rule.

### Interaction with other features

| Feature | Interaction |
|---|---|
| Everything listed in the block design | Same behavior: balancer, PG autoscaler limits on Ceph v19 and Tentacle up to v20.3.0, `ceph df` MAX AVAIL, `primary-affinity`. |
| CephFS mirroring, snapshots, quotas | Unaffected. They do not depend on the crush rule of the data pool. |
| Subvolume clones and snapshot restores | A clone is written to the pool of the destination subvolume. Cloning across per-zone pools works and moves the data. |
| Erasure coded data pools | Not applicable. `writeAffinity` is part of `replicated`, and `replicated` and `erasureCoded` are exclusive. |
| Stretch clusters | Same as block pools: size must be 4 and the entries must span both data zones. |

## Alternatives considered

| Alternative | Why not |
|---|---|
| Allow `writeAffinity` on the metadata pool too | No zone to pin to while the active MDS can run anywhere. Can be revisited together with MDS zone placement. |
| Separate `CephFilesystem` per zone | Works today with `crushRoot` per zone but loses cross-zone redundancy and needs one MDS set per zone. |
| `CephBlockPool` with `application: cephfs` added via `ceph fs add_data_pool` | Not managed by the CephFilesystem, and Rook would not add the pool to the filesystem. |

## Limitations

- No topology-based provisioning for CephFS in ceph-csi, so pool selection is per StorageClass or subvolume
  group.
- Backtrace writes go to the default data pool, see [Default data pool](#default-data-pool).
- Removing a data pool from `dataPools` does not remove it from the filesystem; this is existing behavior.

## Implementation and test plan

1. API godoc and regenerated CRDs.
2. `ValidateFilesystemDataPoolSpec`, `validateFilesystem` change and the metadata pool error message, with unit
   tests for an accepted data pool, a rejected metadata pool and a rejected object store pool.
3. Export `WriteAffinityCrushRuleMismatch` and emit the event from the CephFilesystem controller, with a unit
   test.
4. Documentation: `ceph-filesystem-crd.md`, the block pool CRD doc, an example manifest
   `deploy/examples/filesystem-write-affinity.yaml`, and `PendingReleaseNotes.md`.
5. Integration test on a multi-zone cluster: a filesystem with two write affinity data pools, then check with
   `ceph pg ls-by-pool` that every acting primary is in the first zone of its pool.
