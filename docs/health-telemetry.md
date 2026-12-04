# Passthrough GPU health telemetry

The passthrough plugin emits JSON lines to stdout describing inventory and
declared device health. A GPU can remain declared unhealthy after its VFIO path
returns. Periodic snapshots measure sustained capacity loss without counting
repeated error messages as additional failures. The proposed downstream KPI is:

```
observed device-plugin healthy capacity =
  healthy GPU-minutes / (healthy + unhealthy GPU-minutes) * 100
```

This change supplies source observations, not collection, aggregation, alerts or
a fleet SLO. Device health decisions, allocation and the existing file-watch
recovery policy are unchanged. vGPU is outside scope.

## Events and schema

All events carry `schema_version=1`, `source_tool=kubevirt-gpu-device-plugin`,
`observed_at` (UTC), `observer_epoch`, `sequence`, `dropped_events`, and
`output_errors`. Per-resource events include `gpu_type` (canonical plugin device
name) and `resource_name` (including the configured alias).

| Event | Meaning |
| --- | --- |
| `gpu_device_discovery` | Node-wide discovery result, even when empty; `discovery_status` is `complete`, `partial` or `failed`. |
| `gpu_device_inventory` | Canonical BDF inventory at the start of a health observer epoch. |
| `gpu_device_health_observer` | Observer status and reason: initialization, setup failure, watch error or shutdown. |
| `gpu_device_health_changed` | An actual change in stored health, with BDF, previous/new health and filesystem reason. Duplicate notifications add no transitions. |
| `gpu_device_health_snapshot` | Initial, observer-status or periodic sample. Only `snapshot_kind=periodic` is a time sample. |

Snapshots repeat unique BDFs and their health in `devices`. Two BDFs sharing an
IOMMU group remain two GPUs; an alias does not create another population.
Node-wide discovery is coverage evidence and must not be added to resource
snapshots as a second denominator. Counts always satisfy:

```
known_devices = healthy_devices + unhealthy_devices + unknown_devices
```

Devices begin **Unknown** in telemetry despite the plugin's default Healthy
value. Only successful watcher initialization makes mapped/watched devices
contribute their declared health. Unmapped devices remain unknown. Setup failure
or an asynchronous fsnotify error makes the observation set unknown without
changing advertised health. Uncertainty clears in a newly initialized epoch.

`observer_status=running` means setup completed without a subsequently reported
observer error. It does not certify that the watch policy can detect every future
filesystem change. In particular, this change does not repair the existing
file-removal/recreation recovery limitation.

Example snapshot (illustrative, not production data):

```json
{
  "schema_version": 1,
  "source_tool": "kubevirt-gpu-device-plugin",
  "event_type": "gpu_device_health_snapshot",
  "observed_at": "2026-01-01T00:00:30Z",
  "observer_epoch": "example-observer-epoch",
  "sequence": 12,
  "gpu_type": "GPU_MODEL",
  "resource_name": "nvidia.com/ALIAS",
  "snapshot_kind": "periodic",
  "observer_status": "running",
  "known_devices": 2,
  "healthy_devices": 1,
  "unhealthy_devices": 1,
  "unknown_devices": 0,
  "devices": [
    {"bdf": "0000:01:00.0", "health": "Healthy"},
    {"bdf": "0000:02:00.0", "health": "Unhealthy"}
  ],
  "dropped_events": 0,
  "output_errors": 0
}
```

The controller owns one 30-second ticker per canonical resource set, independent
of gRPC streams and observer restarts. It continues reporting unknown after
startup or monitoring failure. Restart creates a new epoch; initialization is
not a recovery transition. Old watcher termination cannot overwrite a new epoch.

A process-wide queue of 256 records and a separate stdout writer isolate logging
I/O from device handling. Full queues drop records instead of blocking.
`dropped_events` is cumulative for the reporter lifetime (across observer epochs);
`output_errors` is process-wide. Sequence gaps, counter increases and missing
snapshots indicate missing evidence. Delivery on process termination is not
guaranteed. JSON has no logger timestamp prefix; existing text logs are unchanged.

## Downstream calculation contract

1. Validate the schema/counts; enrich from trusted Kubernetes metadata with
   cluster, node identity and pod UID. Keep BDFs, epochs, pod UIDs and sequences out
   of metric labels.
2. Deduplicate `(cluster, node, pod UID, gpu_type, observer_epoch, sequence)`.
   Conflicting duplicate payloads invalidate the period. Use BDF identity to
   prevent overlapping processes or aliases counting a GPU twice.
3. Select at most one periodic sample per canonical set per UTC 30-second bucket:
   the latest by `observed_at`, then sequence, within one epoch. Each accepted
   sample contributes 0.5 times its counts in GPU-minutes. This estimates
   device-time at 30-second resolution and can miss shorter excursions.
   Initial/status/transition records add no time samples.
4. Mark missing, conflicting, lossy and epoch-boundary buckets unknown. Never
   carry healthy state indefinitely. Carry previously known BDFs across restarts
   and missing inventories as unknown until an explicit retirement decision.
   Reconstruct the inventory at the reporting window's start; without that
   history, coverage is incomplete.
5. Sum device-minutes before division. Report unhealthy/unknown GPU-minutes,
   observation coverage and inventory coverage beside the percentage. A zero
   denominator is no data. Do not present a known-only ratio as a complete fleet
   score when coverage is incomplete.

Four GPUs with three unhealthy for ten fully observed minutes contribute 10
healthy and 30 unhealthy GPU-minutes: 25% healthy capacity. Four unhealthy GPUs
still contribute four GPUs to the denominator.

## Limits and verification

This measures **plugin-declared health**, not a CUDA test, idle capacity,
successful VM attachment, a confirmed kubelet Node-status update or a GitHub job
outcome. A transition is recorded when the declaration changes, independently of
gRPC send success. No kubelet acknowledgment is claimed.

Discovery sees supported VFIO-bound GPUs only. `complete` means no discovery read
errors were observed, not that all physical GPUs were found. A GPU never seen at
startup needs an independent expected-inventory source. Empty discovery does not
prove health; process death requires detecting missing snapshots. Restart is not
recovery evidence: report interrupted and open unhealthy episodes alongside
completed recoveries.

Tests cover capacity arithmetic, duplicate events, all-unhealthy inventory,
unknown mappings, watcher setup failure, shared groups, aliases, stale observer
termination, dropped records, reporting after failure, ListAndWatch integration
and concurrent snapshots. Before publishing the KPI, implement schema validation,
collection routing, bucket/deduplication fixtures and staging end-to-end checks.
