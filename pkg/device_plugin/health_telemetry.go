// Copyright 2026 NVIDIA CORPORATION. All rights reserved.

package device_plugin

import (
	"crypto/rand"
	"encoding/json"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
)

const healthSnapshotInterval = 30 * time.Second

type deviceHealthRecord struct {
	BDF    string `json:"bdf"`
	Health string `json:"health"`
}

// Identity from Kubernetes (cluster, node and pod UID) must be added by the
// collector. BDFs and epochs are log fields, not metric labels.
type gpuHealthEvent struct {
	SchemaVersion    int                  `json:"schema_version"`
	SourceTool       string               `json:"source_tool"`
	EventType        string               `json:"event_type"`
	ObservedAt       time.Time            `json:"observed_at"`
	ObserverEpoch    string               `json:"observer_epoch"`
	Sequence         uint64               `json:"sequence"`
	GPUType          string               `json:"gpu_type,omitempty"`
	ResourceName     string               `json:"resource_name,omitempty"`
	SnapshotKind     string               `json:"snapshot_kind,omitempty"`
	ObserverStatus   string               `json:"observer_status,omitempty"`
	DiscoveryStatus  string               `json:"discovery_status,omitempty"`
	Reason           string               `json:"reason,omitempty"`
	BDF              string               `json:"bdf,omitempty"`
	PreviousHealth   string               `json:"previous_health,omitempty"`
	Health           string               `json:"health,omitempty"`
	KnownDevices     int                  `json:"known_devices"`
	HealthyDevices   int                  `json:"healthy_devices"`
	UnhealthyDevices int                  `json:"unhealthy_devices"`
	UnknownDevices   int                  `json:"unknown_devices"`
	Devices          []deviceHealthRecord `json:"devices,omitempty"`
	DroppedEvents    uint64               `json:"dropped_events"`
	OutputErrors     uint64               `json:"output_errors"`
}

// A single bounded, nonblocking queue keeps telemetry I/O off device handling
// goroutines. Lost records invalidate downstream time buckets; they must never
// be interpreted as healthy time. The worker lives for the process lifetime.
var gpuEventQueue = make(chan gpuHealthEvent, 256)
var gpuEventWriter sync.Once
var gpuOutputErrors atomic.Uint64

func emitGPUEvent(event gpuHealthEvent) bool {
	gpuEventWriter.Do(func() {
		go func() {
			encoder := json.NewEncoder(os.Stdout)
			for event := range gpuEventQueue {
				if err := encoder.Encode(event); err != nil {
					gpuOutputErrors.Add(1)
				}
			}
		}()
	})
	select {
	case gpuEventQueue <- event:
		return true
	default:
		return false
	}
}

// healthTelemetry owns a synchronized copy of declared health, never the
// mutable protobuf objects used by ListAndWatch. One reporter serves all
// ListAndWatch streams for a canonical device set, including resource aliases.
type healthTelemetry struct {
	mu       sync.Mutex
	epoch    string
	sequence uint64
	dropped  uint64
	gpuType  string
	resource string
	status   string
	health   map[string]string
	watched  map[string]bool
	emit     func(gpuHealthEvent) bool
}

func newHealthTelemetry(gpuType, resource string, devices []*pluginapi.Device, emit func(gpuHealthEvent) bool) *healthTelemetry {
	t := &healthTelemetry{
		epoch: rand.Text(), gpuType: gpuType, resource: resource,
		status: "initializing", health: make(map[string]string),
		watched: make(map[string]bool), emit: emit,
	}
	for _, device := range devices {
		t.health[device.ID] = device.Health
	}
	return t
}

func (t *healthTelemetry) eventLocked(kind string) gpuHealthEvent {
	event := gpuHealthEvent{
		SchemaVersion: 1, SourceTool: "kubevirt-gpu-device-plugin", EventType: kind,
		ObservedAt: time.Now().UTC(), ObserverEpoch: t.epoch,
		GPUType: t.gpuType, ResourceName: t.resource, ObserverStatus: t.status,
		KnownDevices: len(t.health),
	}
	for bdf, declared := range t.health {
		health := "Unknown"
		if t.status == "running" && t.watched[bdf] {
			health = declared
		}
		switch health {
		case pluginapi.Healthy:
			event.HealthyDevices++
		case pluginapi.Unhealthy:
			event.UnhealthyDevices++
		default:
			health = "Unknown"
			event.UnknownDevices++
		}
		event.Devices = append(event.Devices, deviceHealthRecord{BDF: bdf, Health: health})
	}
	sort.Slice(event.Devices, func(i, j int) bool { return event.Devices[i].BDF < event.Devices[j].BDF })
	return event
}

func (t *healthTelemetry) emitLocked(event gpuHealthEvent) {
	t.sequence++
	event.Sequence = t.sequence
	event.DroppedEvents = t.dropped
	event.OutputErrors = gpuOutputErrors.Load()
	if !t.emit(event) {
		t.dropped++
	}
}

func (t *healthTelemetry) snapshot(kind string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	event := t.eventLocked("gpu_device_health_snapshot")
	event.SnapshotKind = kind
	t.emitLocked(event)
}

// run is started once by the controller, not by each gRPC stream or restart.
// It keeps reporting unknown after an observer or plugin startup failure.
func (t *healthTelemetry) run(stop <-chan struct{}) {
	ticker := time.NewTicker(healthSnapshotInterval)
	defer ticker.Stop()
	t.runWithTicks(stop, ticker.C)
}

func (t *healthTelemetry) runWithTicks(stop <-chan struct{}, ticks <-chan time.Time) {
	t.snapshot("initial")
	for {
		select {
		case <-ticks:
			t.snapshot("periodic")
		case <-stop:
			t.observerStatus("", "stopped", "controller_stopped")
			return
		}
	}
}

func (t *healthTelemetry) beginObserver() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.epoch, t.sequence = rand.Text(), 0
	t.status = "initializing"
	t.watched = make(map[string]bool)
	t.emitLocked(t.eventLocked("gpu_device_inventory"))
	event := t.eventLocked("gpu_device_health_snapshot")
	event.SnapshotKind = "initial"
	t.emitLocked(event)
	return t.epoch
}

func (t *healthTelemetry) watchDevice(epoch, bdf string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if epoch == t.epoch {
		t.watched[bdf] = true
	}
}

func (t *healthTelemetry) observerStatus(epoch, status, reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	// A terminating old watcher must not overwrite a newly started observer.
	if epoch != "" && epoch != t.epoch {
		return
	}
	t.status = status
	event := t.eventLocked("gpu_device_health_observer")
	event.Reason = reason
	t.emitLocked(event)
	event = t.eventLocked("gpu_device_health_snapshot")
	event.SnapshotKind = "observer_status"
	t.emitLocked(event)
}

func (t *healthTelemetry) healthChanged(bdf, health, reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	previous, exists := t.health[bdf]
	if !exists || previous == health {
		return
	}
	t.health[bdf] = health
	event := t.eventLocked("gpu_device_health_changed")
	event.BDF, event.PreviousHealth, event.Health, event.Reason = bdf, previous, health, reason
	t.emitLocked(event)
}

func emitDiscoveryResult(status string) {
	// Discovery is a node-wide inventory result. Per-resource inventory records
	// follow; consumers must not add both populations to the denominator.
	devices := []*pluginapi.Device{}
	for _, group := range deviceMap {
		for _, device := range group {
			devices = append(devices, &pluginapi.Device{ID: device.addr})
		}
	}
	t := newHealthTelemetry("", "", devices, emitGPUEvent)
	event := t.eventLocked("gpu_device_discovery")
	event.DiscoveryStatus = status
	t.emitLocked(event)
}
