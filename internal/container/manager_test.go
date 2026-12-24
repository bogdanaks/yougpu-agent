package container

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bogdanaks/yougpu-agent/internal/client"
)

func ptrStr(s string) *string   { return &s }
func ptrF64(f float64) *float64 { return &f }

func sampleSpec() *client.AgentContainerSpec {
	return &client.AgentContainerSpec{
		Image:      "pytorch/pytorch:latest",
		RunCommand: nil,
		Env:        map[string]string{"B": "2", "A": "1"},
		Volumes:    []client.ContainerVolume{{Host: "/data", Container: "/workspace"}},
		ShmSizeGB:  ptrF64(8),
		GPU:        true,
	}
}

func TestSpecHashStableRegardlessOfEnvOrder(t *testing.T) {
	a := sampleSpec()
	b := sampleSpec()
	b.Env = map[string]string{"A": "1", "B": "2"}
	if SpecHash(a) != SpecHash(b) {
		t.Fatalf("hash must be independent of map literal order")
	}
}

func TestSpecHashChangesOnContentChange(t *testing.T) {
	a := sampleSpec()
	b := sampleSpec()
	b.Image = "pytorch/pytorch:2.0"
	if SpecHash(a) == SpecHash(b) {
		t.Fatalf("hash must change when image changes")
	}
}

func TestSpecHashNil(t *testing.T) {
	if SpecHash(nil) != "" {
		t.Fatalf("nil spec hash must be empty")
	}
}

func TestDecide(t *testing.T) {
	hash := SpecHash(sampleSpec())
	cases := []struct {
		name    string
		hasSpec bool
		obs     Observed
		want    Action
	}{
		{"no spec, no container", false, Observed{}, ActionNone},
		{"no spec, orphan container", false, Observed{Exists: true, Running: true}, ActionRemove},
		{"spec, missing", true, Observed{}, ActionApply},
		{"spec, running matching hash", true, Observed{Exists: true, Running: true, SpecHash: hash}, ActionNone},
		{"spec, running stale hash", true, Observed{Exists: true, Running: true, SpecHash: "old"}, ActionApply},
		{"spec, exists but stopped", true, Observed{Exists: true, Running: false, SpecHash: hash}, ActionApply},
	}
	for _, c := range cases {
		if got := Decide(c.hasSpec, hash, c.obs); got != c.want {
			t.Errorf("%s: Decide=%v want %v", c.name, got, c.want)
		}
	}
}

func TestRunArgsContainsCoreFlags(t *testing.T) {
	m := NewManager(nil, nil, "", testLogger())
	args := m.runArgs(sampleSpec(), "deadbeef")
	joined := strings.Join(args, " ")
	for _, want := range []string{
		"run -d", "--name app_container", "--init", "--restart unless-stopped", "--network host",
		"--label yougpu.managed=true", "--label yougpu.spec.hash=deadbeef",
		"--gpus all", "--shm-size=8g", "-v /data:/workspace:rw,rslave ",
		"-e A=1", "-e B=2", "pytorch/pytorch:latest",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("runArgs missing %q in: %s", want, joined)
		}
	}
}

func TestRunArgsRunCommandAppended(t *testing.T) {
	m := NewManager(nil, nil, "", testLogger())
	spec := sampleSpec()
	spec.RunCommand = ptrStr("python main.py")
	args := m.runArgs(spec, "h")
	joined := strings.Join(args, " ")
	if !strings.HasSuffix(joined, "pytorch/pytorch:latest sh -c python main.py") {
		t.Errorf("run command must follow image: %s", joined)
	}
}

func TestRunArgsNoShmFallsBackToIpcHost(t *testing.T) {
	m := NewManager(nil, nil, "", testLogger())
	spec := sampleSpec()
	spec.ShmSizeGB = nil
	joined := strings.Join(m.runArgs(spec, "h"), " ")
	if !strings.Contains(joined, "--ipc=host") || strings.Contains(joined, "--shm-size") {
		t.Errorf("expected --ipc=host fallback, got: %s", joined)
	}
}

type scriptExec struct {
	t        *testing.T
	inspect  string
	inspErr  error
	runCalls *[]string
}

func (s scriptExec) Run(_ context.Context, _ time.Duration, name string, args ...string) (string, error) {
	if name == "docker" && len(args) > 0 && args[0] == "inspect" {
		return s.inspect, s.inspErr
	}
	if s.runCalls != nil {
		*s.runCalls = append(*s.runCalls, name+" "+strings.Join(args, " "))
	}
	return "", nil
}

type fakePuller struct {
	pulled   []string
	progress []PullProgress
	err      error
	order    *[]string
}

func (p *fakePuller) Pull(_ context.Context, image string, onProgress func(PullProgress)) error {
	p.pulled = append(p.pulled, image)
	if p.order != nil {
		*p.order = append(*p.order, "pull")
	}
	for _, pp := range p.progress {
		if onProgress != nil {
			onProgress(pp)
		}
	}
	return p.err
}

func TestReconcileCallsGateBetweenPullAndRun(t *testing.T) {
	spec := sampleSpec()
	spec.Volumes = nil
	var order []string
	puller := &fakePuller{order: &order}
	m := NewManager(scriptExec{t: t, inspect: "", inspErr: fmt.Errorf("No such object"), runCalls: &order}, puller, "", testLogger())

	_ = m.Reconcile(context.Background(), spec, func() bool { order = append(order, "gate"); return true })

	pull, gate, run := -1, -1, -1
	for i, c := range order {
		switch {
		case c == "pull":
			pull = i
		case c == "gate":
			gate = i
		case strings.Contains(c, "docker run -d"):
			run = i
		}
	}
	if pull < 0 || gate < 0 || run < 0 {
		t.Fatalf("expected pull, gate and run, got %v", order)
	}
	if !(pull < gate && gate < run) {
		t.Errorf("gate must sit between pull and run, got %v", order)
	}
}

func TestReconcileDoesNotStartWhenGateCloses(t *testing.T) {
	spec := sampleSpec()
	spec.Volumes = nil
	var order []string
	m := NewManager(scriptExec{t: t, inspect: "", inspErr: fmt.Errorf("No such object"), runCalls: &order}, &fakePuller{order: &order}, "", testLogger())

	obs := m.Reconcile(context.Background(), spec, func() bool { return false })

	for _, c := range order {
		if strings.Contains(c, "docker run") || strings.Contains(c, "docker rm") {
			t.Fatalf("container touched with closed gate: %v", order)
		}
	}
	if obs.ObservedState != client.ContainerPulling {
		t.Fatalf("want pulling, got %s", obs.ObservedState)
	}
}

func TestReconcileSkipsGateWhenNothingToApply(t *testing.T) {
	spec := sampleSpec()
	hash := SpecHash(spec)
	gated := false
	m := NewManager(scriptExec{t: t, inspect: "true|" + hash}, &fakePuller{}, "", testLogger())

	_ = m.Reconcile(context.Background(), spec, func() bool { gated = true; return true })

	if gated {
		t.Error("gate must not be called when the running container already matches the spec")
	}
}

func TestReconcileNoopWhenRunningMatches(t *testing.T) {
	spec := sampleSpec()
	hash := SpecHash(spec)
	var calls []string
	puller := &fakePuller{}
	m := NewManager(scriptExec{t: t, inspect: "true|" + hash, runCalls: &calls}, puller, "", testLogger())

	obs := m.Reconcile(context.Background(), spec, nil)
	if obs.ObservedState != client.ContainerRunning {
		t.Fatalf("want running, got %s", obs.ObservedState)
	}
	if len(puller.pulled) != 0 {
		t.Fatalf("must not pull matching container, pulled: %v", puller.pulled)
	}
	for _, c := range calls {
		if strings.Contains(c, "docker run") {
			t.Fatalf("must not recreate matching container, but called: %s", c)
		}
	}
}

func TestReconcileAppliesWhenAbsent(t *testing.T) {
	spec := sampleSpec()
	spec.Volumes = nil
	var calls []string
	puller := &fakePuller{}
	m := NewManager(scriptExec{t: t, inspect: "", inspErr: fmt.Errorf("Error: No such object: app_container"), runCalls: &calls}, puller, "", testLogger())

	_ = m.Reconcile(context.Background(), spec, nil)
	if len(puller.pulled) != 1 || puller.pulled[0] != "pytorch/pytorch:latest" {
		t.Fatalf("expected pull of image, pulled: %v", puller.pulled)
	}
	if !strings.Contains(strings.Join(calls, " || "), "docker run -d") {
		t.Fatalf("expected run on absent container, calls: %v", calls)
	}
}

func TestReconcileEmitsPhases(t *testing.T) {
	spec := sampleSpec()
	spec.Volumes = nil
	hash := SpecHash(spec)
	var calls []string
	puller := &fakePuller{progress: []PullProgress{{Percent: 50, LayersDone: 1, LayersTotal: 2}}}
	m := NewManager(scriptExec{t: t, inspect: "", inspErr: fmt.Errorf("No such object"), runCalls: &calls}, puller, "", testLogger())

	var phases []string
	m.SetReporter(func(_ context.Context, obs client.AgentContainerObserved) {
		phases = append(phases, obs.ObservedState)
		if obs.ObservedState == client.ContainerPulling && obs.Progress != nil && *obs.Progress == 50 {
			if obs.Detail == nil || *obs.Detail != "1/2" {
				t.Errorf("expected detail 1/2, got %v", obs.Detail)
			}
			if obs.SpecHash != hash {
				t.Errorf("expected spec hash %s, got %s", hash, obs.SpecHash)
			}
		}
	})

	_ = m.Reconcile(context.Background(), spec, nil)
	joined := strings.Join(phases, ",")
	if !strings.HasPrefix(joined, "pulling,") {
		t.Fatalf("first phase must be pulling, got: %s", joined)
	}
	if !strings.Contains(joined, "starting") {
		t.Fatalf("expected starting phase before run, got: %s", joined)
	}
	pullingIdx := strings.Index(joined, "pulling")
	startingIdx := strings.Index(joined, "starting")
	if startingIdx < pullingIdx {
		t.Fatalf("starting must come after pulling, got: %s", joined)
	}
}

func TestReconcileRemovesOrphanWhenNoSpec(t *testing.T) {
	var calls []string
	m := NewManager(scriptExec{t: t, inspect: "true|", runCalls: &calls}, nil, "", testLogger())

	obs := m.Reconcile(context.Background(), nil, nil)
	if obs.ObservedState != client.ContainerAbsent {
		t.Fatalf("want absent after removing orphan, got %s", obs.ObservedState)
	}
	if !strings.Contains(strings.Join(calls, " "), "docker rm -f app_container") {
		t.Fatalf("expected rm -f, calls: %v", calls)
	}
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestSuccessfulRunLeavesStartedMarker(t *testing.T) {
	spec := sampleSpec()
	spec.Volumes = nil
	dir := t.TempDir()
	m := NewManager(scriptExec{t: t, inspect: "", inspErr: fmt.Errorf("No such object")}, &fakePuller{}, dir, testLogger())

	m.Reconcile(context.Background(), spec, func() bool { return false })
	if _, err := os.Stat(filepath.Join(dir, StartedMarker)); err == nil {
		t.Fatal("marker written although the container never started")
	}

	m.Reconcile(context.Background(), spec, nil)
	if _, err := os.Stat(filepath.Join(dir, StartedMarker)); err != nil {
		t.Fatalf("marker missing after docker run: %v", err)
	}
}

func TestRunningContainerLeavesStartedMarker(t *testing.T) {
	spec := sampleSpec()
	dir := t.TempDir()
	m := NewManager(scriptExec{t: t, inspect: "true|" + SpecHash(spec)}, &fakePuller{}, dir, testLogger())

	m.Reconcile(context.Background(), spec, nil)

	if _, err := os.Stat(filepath.Join(dir, StartedMarker)); err != nil {
		t.Fatalf("marker missing for a running container: %v", err)
	}
}

type failingRun struct{ scriptExec }

func (f failingRun) Run(ctx context.Context, d time.Duration, name string, args ...string) (string, error) {
	if name == "docker" && len(args) > 0 && args[0] == "run" {
		return "", fmt.Errorf("docker run failed")
	}
	return f.scriptExec.Run(ctx, d, name, args...)
}

func TestFailedRunLeavesNoStartedMarker(t *testing.T) {
	spec := sampleSpec()
	spec.Volumes = nil
	dir := t.TempDir()
	m := NewManager(failingRun{scriptExec{t: t, inspect: "", inspErr: fmt.Errorf("No such object")}}, &fakePuller{}, dir, testLogger())

	m.Reconcile(context.Background(), spec, nil)

	if _, err := os.Stat(filepath.Join(dir, StartedMarker)); err == nil {
		t.Fatal("marker written after a failed docker run")
	}
}

func TestRestartKeepsTheSameContainer(t *testing.T) {
	var calls []string
	m := NewManager(scriptExec{t: t, inspect: "true|x", runCalls: &calls}, &fakePuller{}, "", testLogger())

	if err := m.Restart(context.Background()); err != nil {
		t.Fatalf("restart: %v", err)
	}

	if len(calls) != 1 || !strings.HasPrefix(calls[0], "docker restart ") || !strings.HasSuffix(calls[0], " app_container") {
		t.Fatalf("want a single docker restart of app_container, got %v", calls)
	}
}

func TestPauseAndResumeTouchOnlyTheApp(t *testing.T) {
	ex := &flakyExec{}
	m := NewManager(ex, &fakePuller{}, "", testLogger())

	if err := m.Pause(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.Resume(context.Background()); err != nil {
		t.Fatal(err)
	}

	if strings.Join(ex.calls, ";") != "docker pause app_container;docker unpause app_container" {
		t.Fatalf("calls %v", ex.calls)
	}
}

func TestPauseWithoutAContainerIsNotAnError(t *testing.T) {
	for _, msg := range []string{
		"Error response from daemon: No such container: app_container",
		"Error response from daemon: container abc is not running",
	} {
		m := NewManager(&flakyExec{runErr: errors.New(msg)}, &fakePuller{}, "", testLogger())
		if err := m.Pause(context.Background()); err != nil {
			t.Fatalf("%s: %v", msg, err)
		}
	}
	m := NewManager(&flakyExec{runErr: errors.New("Cannot connect to the Docker daemon")}, &fakePuller{}, "", testLogger())
	if err := m.Pause(context.Background()); err == nil {
		t.Fatal("failed pause hidden")
	}
}

func TestContainerLeftPausedIsResumed(t *testing.T) {
	spec := sampleSpec()
	spec.Volumes = nil
	hash := SpecHash(spec)
	ex := &flakyExec{inspect: "true|" + hash + "|abc|0|0001-01-01T00:00:00Z|true"}
	m := NewManager(ex, &fakePuller{}, "", testLogger())

	obs := m.Reconcile(context.Background(), spec, nil)

	if obs.ObservedState != client.ContainerRunning || strings.Join(ex.calls, ";") != "docker unpause app_container" {
		t.Fatalf("obs %+v calls %v", obs, ex.calls)
	}

	ex.inspect, ex.calls = "true|"+hash+"|abc|0|0001-01-01T00:00:00Z|false", nil
	m.Reconcile(context.Background(), spec, nil)
	if len(ex.calls) != 0 {
		t.Fatalf("running container touched: %v", ex.calls)
	}
}

type flakyExec struct {
	runErr  error
	inspect string
	inspErr error
	calls   []string
}

func (f *flakyExec) Run(_ context.Context, _ time.Duration, name string, args ...string) (string, error) {
	if name == "docker" && len(args) > 0 && args[0] == "inspect" {
		return f.inspect, f.inspErr
	}
	f.calls = append(f.calls, name+" "+strings.Join(args, " "))
	return "", f.runErr
}

func TestInspectFailureKeepsLastObservation(t *testing.T) {
	spec := sampleSpec()
	spec.Volumes = nil
	hash := SpecHash(spec)
	ex := &flakyExec{inspect: "true|" + hash}
	puller := &fakePuller{}
	m := NewManager(ex, puller, "", testLogger())

	if obs := m.Reconcile(context.Background(), spec, nil); obs.ObservedState != client.ContainerRunning {
		t.Fatalf("want running, got %+v", obs)
	}
	ex.inspect, ex.inspErr = "", fmt.Errorf("docker inspect app_container: signal: killed (stderr: )")

	obs := m.Reconcile(context.Background(), spec, func() bool { return true })

	if len(puller.pulled) != 0 || len(ex.calls) != 0 {
		t.Fatalf("spec applied although docker did not answer: pulled %v, calls %v", puller.pulled, ex.calls)
	}
	if obs.ObservedState != client.ContainerRunning || obs.SpecHash != hash || obs.LastError != nil {
		t.Fatalf("last observation must be repeated, got %+v", obs)
	}

	ex.inspect, ex.inspErr = "true|"+hash, nil
	if obs := m.Reconcile(context.Background(), spec, nil); obs.ObservedState != client.ContainerRunning || len(ex.calls) != 0 {
		t.Fatalf("next tick must observe again, got %+v calls %v", obs, ex.calls)
	}
}

func TestInspectFailureWithoutHistoryIsNotAnError(t *testing.T) {
	spec := sampleSpec()
	spec.Volumes = nil
	ex := &flakyExec{inspErr: fmt.Errorf("Cannot connect to the Docker daemon at unix:///var/run/docker.sock")}
	puller := &fakePuller{}
	m := NewManager(ex, puller, "", testLogger())

	obs := m.Reconcile(context.Background(), spec, func() bool { return true })

	if len(puller.pulled) != 0 || len(ex.calls) != 0 {
		t.Fatalf("spec applied although docker did not answer: pulled %v, calls %v", puller.pulled, ex.calls)
	}
	if obs.ObservedState == client.ContainerError || obs.ObservedState == client.ContainerAbsent || obs.LastError != nil {
		t.Fatalf("unknown container must not look failed or gone, got %+v", obs)
	}

	m.Reconcile(context.Background(), nil, nil)
	if len(ex.calls) != 0 {
		t.Fatalf("container removed although docker did not answer: %v", ex.calls)
	}
}
