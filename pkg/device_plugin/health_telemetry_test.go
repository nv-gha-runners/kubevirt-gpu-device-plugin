// Copyright 2026 NVIDIA CORPORATION. All rights reserved.

package device_plugin

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
)

type healthEventRecorder struct {
	mu     sync.Mutex
	events []gpuHealthEvent
}

func (r *healthEventRecorder) emit(event gpuHealthEvent) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
	return true
}

func (r *healthEventRecorder) all() []gpuHealthEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]gpuHealthEvent(nil), r.events...)
}

func telemetryFixture() (*healthTelemetry, *healthEventRecorder) {
	recorder := &healthEventRecorder{}
	devices := []*pluginapi.Device{
		{ID: "0000:01:00.0", Health: pluginapi.Healthy},
		{ID: "0000:02:00.0", Health: pluginapi.Healthy},
		{ID: "0000:03:00.0", Health: pluginapi.Healthy},
		{ID: "0000:04:00.0", Health: pluginapi.Healthy},
	}
	return newHealthTelemetry("GPU_MODEL", "nvidia.com/ALIAS", devices, recorder.emit), recorder
}

func initializeObserver(t *healthTelemetry) string {
	epoch := t.beginObserver()
	for bdf := range t.health {
		t.watchDevice(epoch, bdf)
	}
	t.observerStatus(epoch, "running", "health_observer_initialized")
	return epoch
}

func TestHealthTelemetryCapacityAndDuplicateEvents(t *testing.T) {
	reporter, recorder := telemetryFixture()
	reporter.snapshot("initial")
	initial := recorder.all()[0]
	if initial.HealthyDevices != 0 || initial.UnknownDevices != 4 {
		t.Fatalf("constructor defaults must not establish health: %+v", initial)
	}
	initializeObserver(reporter)
	for _, bdf := range []string{"0000:02:00.0", "0000:03:00.0", "0000:04:00.0"} {
		reporter.healthChanged(bdf, pluginapi.Unhealthy, "vfio_device_path_removed")
		reporter.healthChanged(bdf, pluginapi.Unhealthy, "vfio_device_path_removed")
	}
	// Twenty periodic samples represent ten minutes at the documented cadence.
	for range 20 {
		reporter.snapshot("periodic")
	}
	var healthyMinutes, unhealthyMinutes float64
	transitions := 0
	for _, event := range recorder.all() {
		if event.KnownDevices != event.HealthyDevices+event.UnhealthyDevices+event.UnknownDevices {
			t.Fatalf("inconsistent counts: %+v", event)
		}
		if event.EventType == "gpu_device_health_changed" {
			transitions++
		}
		if event.EventType == "gpu_device_health_snapshot" && event.SnapshotKind == "periodic" {
			healthyMinutes += float64(event.HealthyDevices) * 0.5
			unhealthyMinutes += float64(event.UnhealthyDevices) * 0.5
		}
		data, err := json.Marshal(event)
		if err != nil || !json.Valid(data) {
			t.Fatalf("invalid JSON: %s %v", data, err)
		}
	}
	if transitions != 3 || healthyMinutes != 10 || unhealthyMinutes != 30 {
		t.Fatalf("wrong counting: changes=%d healthy=%v unhealthy=%v", transitions, healthyMinutes, unhealthyMinutes)
	}
	if healthyMinutes/(healthyMinutes+unhealthyMinutes) != 0.25 {
		t.Fatal("expected 25% healthy capacity")
	}
	reporter.healthChanged("0000:01:00.0", pluginapi.Unhealthy, "vfio_device_path_removed")
	reporter.snapshot("periodic")
	events := recorder.all()
	last := events[len(events)-1]
	if last.KnownDevices != 4 || last.UnhealthyDevices != 4 {
		t.Fatalf("all-unhealthy denominator lost: %+v", last)
	}
}

func TestHealthTelemetryUnknownFailureAndEpoch(t *testing.T) {
	reporter, recorder := telemetryFixture()
	old := reporter.beginObserver()
	reporter.watchDevice(old, "0000:01:00.0")
	reporter.observerStatus(old, "running", "initialized")
	reporter.snapshot("periodic")
	events := recorder.all()
	last := events[len(events)-1]
	if last.HealthyDevices != 1 || last.UnknownDevices != 3 {
		t.Fatalf("unmapped devices must be unknown: %+v", last)
	}
	reporter.observerStatus(old, "failed", "health_observer_error")
	reporter.snapshot("periodic")
	events = recorder.all()
	if events[len(events)-1].UnknownDevices != 4 {
		t.Fatal("observer failure must invalidate every device")
	}
	current := initializeObserver(reporter)
	if old == current {
		t.Fatal("restart reused observer epoch")
	}
	reporter.observerStatus(old, "stopped", "old_observer_stopped")
	reporter.snapshot("periodic")
	events = recorder.all()
	last = events[len(events)-1]
	if last.ObserverStatus != "running" || last.HealthyDevices != 4 {
		t.Fatalf("old observer overwrote new state: %+v", last)
	}
	for _, event := range events {
		if event.EventType == "gpu_device_health_changed" {
			t.Fatal("restart must not imply recovery")
		}
	}
}

func TestHealthTelemetryDropsAreVisible(t *testing.T) {
	reporter, recorder := telemetryFixture()
	reporter.emit = func(gpuHealthEvent) bool { return false }
	reporter.snapshot("periodic")
	reporter.emit = recorder.emit
	reporter.snapshot("periodic")
	event := recorder.all()[0]
	if event.Sequence != 2 || event.DroppedEvents != 1 {
		t.Fatalf("missing loss evidence: %+v", event)
	}
}

func TestHealthTelemetrySnapshotsContinueAfterFailure(t *testing.T) {
	reporter, _ := telemetryFixture()
	events := make(chan gpuHealthEvent, 16)
	reporter.emit = func(event gpuHealthEvent) bool { events <- event; return true }
	stop, done := make(chan struct{}), make(chan struct{})
	ticks := make(chan time.Time)
	go func() { reporter.runWithTicks(stop, ticks); close(done) }()
	if event := <-events; event.SnapshotKind != "initial" {
		t.Fatalf("missing initial sample: %+v", event)
	}
	reporter.observerStatus("", "failed", "plugin_start_failed")
	<-events
	<-events
	ticks <- time.Now()
	if event := <-events; event.SnapshotKind != "periodic" || event.UnknownDevices != 4 {
		t.Fatalf("failed observer lost coverage: %+v", event)
	}
	close(stop)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reporter did not stop")
	}
}

type telemetryListAndWatchServer struct {
	grpc.ServerStream
	sent chan *pluginapi.ListAndWatchResponse
}

func (s *telemetryListAndWatchServer) Send(response *pluginapi.ListAndWatchResponse) error {
	s.sent <- response
	return errors.New("test transport failure")
}

func TestHealthTelemetryListAndWatchReportsDeclaredChanges(t *testing.T) {
	dpi := NewGenericDevicePlugin("GPU_MODEL", t.TempDir(), []*pluginapi.Device{{ID: "0000:01:00.0", Health: pluginapi.Healthy}}, &Config{})
	recorder := &healthEventRecorder{}
	dpi.telemetry.emit = recorder.emit
	initializeObserver(dpi.telemetry)
	dpi.stop = make(chan struct{})
	server := &telemetryListAndWatchServer{sent: make(chan *pluginapi.ListAndWatchResponse, 1)}
	done := make(chan struct{})
	go func() { dpi.ListAndWatch(&pluginapi.Empty{}, server); close(done) }()
	first := <-server.sent
	dpi.unhealthy <- "0000:01:00.0"
	second := <-server.sent
	dpi.unhealthy <- "0000:01:00.0"
	<-server.sent
	dpi.healthy <- "0000:01:00.0"
	<-server.sent
	close(dpi.stop)
	<-done
	if first.Devices[0].Health != pluginapi.Healthy || second.Devices[0].Health != pluginapi.Unhealthy {
		t.Fatal("sent device state was mutated after serialization")
	}
	changes := 0
	for _, event := range recorder.all() {
		if event.EventType == "gpu_device_health_changed" {
			changes++
		}
	}
	if changes != 2 {
		t.Fatalf("expected two changes independent of send outcome, got %d", changes)
	}
}

func TestHealthTelemetryWatcherSetupAndSharedGroup(t *testing.T) {
	oldMap := returnBdfToIommuMap
	defer func() { returnBdfToIommuMap = oldMap }()
	returnBdfToIommuMap = func() map[string]string { return map[string]string{"a": "7", "b": "7"} }
	for _, missing := range []bool{false, true} {
		t.Run(map[bool]string{false: "shared_group", true: "missing_path"}[missing], func(t *testing.T) {
			dir := t.TempDir()
			if !missing {
				if err := os.WriteFile(filepath.Join(dir, "7"), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			dpi := NewGenericDevicePlugin("MODEL", dir, []*pluginapi.Device{{ID: "a", Health: pluginapi.Healthy}, {ID: "b", Health: pluginapi.Healthy}, {ID: "unmapped", Health: pluginapi.Healthy}}, &Config{GPUAliases: []GPUAlias{{GPUName: "MODEL", Alias: "ALIAS"}}})
			dpi.socketPath = filepath.Join(dir, "plugin.sock")
			dpi.stop = make(chan struct{})
			events := make(chan gpuHealthEvent, 32)
			dpi.telemetry.emit = func(event gpuHealthEvent) bool { events <- event; return true }
			done := make(chan error, 1)
			go func() { done <- dpi.healthCheck() }()
			defer close(dpi.stop)
			for {
				select {
				case event := <-events:
					if event.EventType != "gpu_device_health_snapshot" || event.SnapshotKind != "observer_status" {
						continue
					}
					if event.KnownDevices != 3 || event.ResourceName != "nvidia.com/ALIAS" {
						t.Fatalf("wrong inventory/alias: %+v", event)
					}
					if missing {
						if event.UnknownDevices != 3 || event.ObserverStatus != "failed" {
							t.Fatalf("failed setup reported health: %+v", event)
						}
						if err := <-done; err == nil {
							t.Fatal("missing path should fail setup")
						}
					} else {
						if event.HealthyDevices != 2 || event.UnknownDevices != 1 {
							t.Fatalf("shared group or unmapped device counted incorrectly: %+v", event)
						}
						// Stop and join before restoring the global discovery hook.
						dpi.stop <- struct{}{}
						if err := <-done; err != nil {
							t.Fatal(err)
						}
					}
					return
				case <-time.After(3 * time.Second):
					t.Fatal("no observer result")
				}
			}
		})
	}
}

func TestHealthTelemetryConcurrentSnapshots(t *testing.T) {
	reporter, _ := telemetryFixture()
	initializeObserver(reporter)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				reporter.healthChanged("0000:01:00.0", pluginapi.Unhealthy, "removed")
				reporter.snapshot("periodic")
				reporter.healthChanged("0000:01:00.0", pluginapi.Healthy, "created")
			}
		}()
	}
	wg.Wait()
}
