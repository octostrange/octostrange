<p align="center">
  <img src="assets/octostrange-banner.jpg" alt="OctoStrange — peering through 14,000,605 possible schedules" width="100%" />
</p>

# OctoStrange

> *"I went forward in time to view alternate futures — to see all the possible
> outcomes of the coming conflict."*
> *"How many did you see?"*
> *"14,000,605."*
> *"How many did we lose data in?"*
> *"Let's make it zero."*

Distributed storage bugs rarely hide on the happy path — they hide in the
one-in-a-million interleaving where a multipart completion races lifecycle
expiration, a stale OSD notify skips a peering interval's acknowledged writes,
or power loss hits an NVMe drive mid-journal wrap.

**OctoStrange** pairs formal [P](https://p-org.github.io/P/) models of Ceph
protocols — across **RGW**, **CephFS**, **RBD**, **Classic OSD**, **Crimson/SeaStore**,
**Objecter**, **Messenger v2**, and **Multi-RADOS Percolator** — with a PR triage CLI, deterministic
`SyncPoint` latches, a closed-loop **CEGAR (Counterexample-Guided Abstraction
Refinement)** agent (`./octostrange`), post-merge model co-evolution, and a
risk-gated merge queue to surface data-loss, metadata-corruption, and crash
futures before code lands.

**16 formal P models** · **87,812 P LOC** · **1,302 verified scenarios** (`837` holds / `465` violated) · **921 `@ceph-anchor`s** · **65 historical replay cases** · **1,268,000+ P chaos schedules**

## Documentation

| Guide | Contents |
|---|---|
| **[Models](docs/models.md)** | Catalog of all 16 formal P models, properties, scenario counts, shared `common/` components, and `classifier.yaml` risk domains |
| **[Quickstart & Usage](docs/quickstart.md)** | Prerequisites, running P models (`run.sh` / `deep.sh` / `./octostrange`), PR triage, CEGAR agent backends, `vstart` + `SyncPoint` helpers, post-merge sync, and merge queue |
| **[Methodology & Techniques](docs/methodology.md)** | Paired regression witnesses, Smithy/statechart specs, CEGAR loop, deterministic `SyncPoint` soundness gate, post-merge co-evolution, risk-gated merge queue, and empirical replay/blinded results |
| **[Found Issues](docs/found-issues.md)** | Upstream Ceph bugs, PR-review findings, and protocol defects surfaced across all models, with dedicated **Tracker** and **PR** columns |

Additional references: [`AGENT_PLAYBOOK.md`](AGENT_PLAYBOOK.md) (CEGAR phase contract & P 3.1.0 rules) · [`injectors/README.md`](injectors/README.md) (RGW & Crimson/Seastar SyncPoint hook catalogs).

## Quick Start

Running the formal P models needs only the **.NET 8 SDK** and the **P** tool (no Ceph C++ build):

```bash
dotnet tool install --global P

# Run a model against its expect.txt (default: 20,000 PCT-3 schedules)
./run.sh rgw_olh 20000 16

# Verify zero P -tc prefix collisions and expect.txt coverage across all 16 models
./octostrange check-names

# Triage an upstream Ceph PR or run the closed-loop CEGAR agent
./octostrange triage 75026 --ceph /path/to/ceph --run-p --schedules 5000
./octostrange agent 75026 --backend agy --ceph /path/to/ceph --cluster-pr 74065
```

See [Quickstart & Usage](docs/quickstart.md) for all CLI subcommands, supported agent backends (`agy`, `claude`, `codex`, `bobshell`, `cmd`, `manual`), `vstart` incremental builds, post-merge sync, and merge-queue commands.

## Models at a Glance

| Model | Subsystem | Scenarios | Primary Scope |
|---|---|---:|---|
| [`rgw_overwrite`](rgw_overwrite/README.md) | RGW | 612 | Put/Delete/Copy/MPU/dedup/reshard/listing/GC, conditional writes, S3 Smithy API contract, P chaos |
| [`rgw_olh`](rgw_olh/README.md) | RGW | 61 | Versioned & suspended OLH / null-version head duality, LC/cloud/restore/rewrite siblings, P chaos |
| [`rgw_iam_sts`](rgw_iam_sts/README.md) | RGW | 117 | IAM roles/users/keys/groups/policies, STS `AssumeRole`/`GetSessionToken`, IAM/STS Smithy contract, P chaos |
| [`rgw_multisite_sync`](rgw_multisite_sync/README.md) | RGW | 28 | Active-active 2-zone OLH convergence, suspended delete-marker sync, OIDC `mdlog`, forwarded IAM/STS, P chaos |
| [`cephfs_rados_fsync`](cephfs_rados_fsync/README.md) | CephFS | 26 | "RADOS fsync" ([PR `#70356`](https://github.com/ceph/ceph/pull/70356)): `ObjectCacher`, `Filer::probe`, MDS `Locker`, cap flush ordering, P chaos |
| [`cephfs_mds_multirank`](cephfs_mds_multirank/README.md) | CephFS | 43 | Multi-rank MDS `MDCache`/`Migrator` export-import 2PC & abort, dirfrag split/merge, `Locker` caps, cross-MDS rename/unlink, `up:rejoin`, P chaos |
| [`pg_peering`](pg_peering/README.md) | Classic OSD | 15 | Replicated PG peering (`GetInfo`/`GetLog`/`GetMissing`, `up_thru`, `maybe_went_rw`, `osd_lost`), P chaos |
| [`pg_statechart`](pg_statechart/README.md) | Classic OSD | 100 | Full `boost::statechart` `PeeringState` (41 states, 231 reactions), pool migration, recovery/backfill/delete, PG read leases, PG limits, netsplits, P chaos |
| [`osd_fast_ec`](osd_fast_ec/README.md) | Classic OSD | 29 | Fast EC & `PrimaryLogPG` partial-write (`pwlc`) rollback, `waiting_for_ondisk`/`eval_repop`, log-only dup detection, `GetMissing`, mClock `backfill_remove`, P chaos |
| [`rados_percolator`](rados_percolator/README.md) | RADOS Txn | 28 | Multi-RADOS Percolator + Async Commit / 1PC / `max_ts` failover safety (`cls_percolator`), P chaos |
| [`crimson_seastore_rbm`](crimson_seastore_rbm/README.md) | Crimson | 49 | SeaStore RBM, CBJ power-loss & shutdown, `Cache`/OMap/LBA/LogNode lifecycle, `clone_range`, `PROMOTE`/`DEMOTE` tiering, inplace rewrites, P chaos |
| [`crimson_osd_pipeline`](crimson_osd_pipeline/README.md) | Crimson | 39 | Crimson OSD Seastar pipeline, OBC locking, replica reads, `pg_committed_to`, OMAP/backfill recovery, requeue, P chaos |
| [`objecter_client`](objecter_client/README.md) | RADOS Client | 35 | Objecter op/linger/command lifecycles, `SplitOp`, multi-epoch OSDMap, pool EIO/migration, backoffs, cancellation, P chaos |
| [`msgr_v2`](msgr_v2/README.md) | Messenger v2 | 46 | Classic `AsyncMessenger` + Crimson `crimson::net` msgr2 protocol, cross-worker/cross-core handoffs, Classic↔Crimson interop, P chaos |
| [`rbd_layering_snap`](rbd_layering_snap/README.md) | RBD | 39 | `librbd` + `cls_rbd` layering, v1/v2 clones, snapshots, flatten, copy-up, ObjectMap/`FAST_DIFF`, trim, trash, deep-copy, P chaos |
| [`rbd_exclusive_lock`](rbd_exclusive_lock/README.md) | RBD | 35 | `librbd` `ManagedLock`/`ExclusiveLock`, `Watcher`/`ImageWatcher`, `ImageState`/`Refresh`/`Close`/`DisableFeatures`, forwarded RPCs, `cls_lock`, P chaos |

Full model specifications, P LOC breakdowns, `@ceph-anchor` counts, and shared `common/` components are documented in [docs/models.md](docs/models.md).

## References

- Edmund Clarke, Orna Grumberg, Somesh Jha, Yuan Lu, and Helmut Veith. *"Counterexample-Guided Abstraction Refinement."* CAV 2000 / *JACM* 50(5):752–794, 2003.
- Ankush Desai, Vivek Gupta, Ethan Jackson, Shaz Qadeer, Sriram Rajamani, and Damien Zufferey. *"P: Safe Asynchronous Event-Driven Programming."* PLDI 2013 ([p-org.github.io/P](https://p-org.github.io/P/)).
- Daniel Peng and Frank Dabek. *"Large-scale Incremental Processing Using Distributed Transactions and Notifications."* OSDI 2010.
- Dongxu Huang et al. *"TiDB: A Raft-based HTAP Database."* PVLDB 13(12):3072–3084, 2020.
