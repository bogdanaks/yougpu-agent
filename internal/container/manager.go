package container

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bogdanaks/yougpu-agent/internal/client"
	"github.com/bogdanaks/yougpu-agent/internal/fetch"
	"github.com/bogdanaks/yougpu-agent/internal/system"
)

const (
	AppContainerName = "app_container"
	StartedMarker    = "app_container_started"
	labelManaged     = "yougpu.managed"
	labelSpecHash    = "yougpu.spec.hash"
	dockerTimeout    = 5 * time.Second
	pauseTimeout     = 30 * time.Second
	pullTimeout      = 10 * time.Minute
	runTimeout       = 2 * time.Minute
	restartTimeout   = 2 * time.Minute
	reportThrottle   = 5 * time.Second
	maxError         = 1024
	inspectNoExit    = "no such object"
	inspectNotFound  = "No such object"
	containerMissing = "No such container"
	notRunning       = "is not running"
	notPaused        = "is not paused"
	dockerSilent     = "docker не отвечает"
)

type Action int

const (
	ActionNone Action = iota
	ActionApply
	ActionRemove
)

type Observed struct {
	Exists   bool
	Running  bool
	Paused   bool
	SpecHash string

	ID         string
	Restarts   int
	FinishedAt time.Time
}

type Manager struct {
	exec     system.Executor
	puller   Puller
	reporter func(context.Context, client.AgentContainerObserved)
	log      *slog.Logger
	name     string
	stateDir string
	last     *client.AgentContainerObserved
	restarts restarts
	crash    *client.AgentContainerCrash
}

func NewManager(exec system.Executor, puller Puller, stateDir string, log *slog.Logger) *Manager {
	return &Manager{exec: exec, puller: puller, log: log, name: AppContainerName, stateDir: stateDir}
}

func (m *Manager) markStarted() {
	if m.stateDir == "" {
		return
	}
	marker := filepath.Join(m.stateDir, StartedMarker)
	if _, err := os.Stat(marker); err == nil {
		return
	}
	if err := os.WriteFile(marker, nil, 0o644); err != nil {
		m.log.Warn("could not persist container start", "err", err)
	}
}

func (m *Manager) SetReporter(fn func(context.Context, client.AgentContainerObserved)) {
	m.reporter = fn
}

func (m *Manager) emit(ctx context.Context, obs client.AgentContainerObserved) {
	if m.reporter != nil {
		m.reporter(ctx, obs)
	}
}

func SpecHash(spec *client.AgentContainerSpec) string {
	if spec == nil {
		return ""
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return ""
	}
	h := fnv.New64a()
	_, _ = h.Write(raw)
	return strconv.FormatUint(h.Sum64(), 16)
}

func Decide(hasSpec bool, desiredHash string, obs Observed) Action {
	if !hasSpec {
		if obs.Exists {
			return ActionRemove
		}
		return ActionNone
	}
	if obs.Exists && obs.Running && obs.SpecHash == desiredHash {
		return ActionNone
	}
	return ActionApply
}

func (m *Manager) Reconcile(ctx context.Context, spec *client.AgentContainerSpec, beforeStart func() bool) client.AgentContainerObserved {
	hasSpec := spec != nil
	desiredHash := SpecHash(spec)

	obs, err := m.observe(ctx)
	if err != nil {
		if !hasSpec {
			m.log.Debug("container inspect skipped", "err", err)
			return client.AgentContainerObserved{ObservedState: client.ContainerAbsent}
		}
		m.log.Warn("container inspect failed, keeping the last observation until the next tick", "err", err)
		return m.unknown(desiredHash)
	}
	if obs.Paused {
		m.log.Warn("container was left paused, resuming it", "name", m.name)
		if err := m.Resume(ctx); err != nil {
			m.log.Error("container resume failed", "err", err)
		}
	}
	m.followRestarts(ctx, obs)
	result := m.converge(ctx, spec, hasSpec, desiredHash, obs, beforeStart)
	result.Crash = m.crash
	m.last = &result
	return result
}

func (m *Manager) unknown(desiredHash string) client.AgentContainerObserved {
	if m.last != nil {
		return *m.last
	}
	detail := dockerSilent
	return client.AgentContainerObserved{ObservedState: client.ContainerStarting, SpecHash: desiredHash, Detail: &detail}
}

func (m *Manager) converge(ctx context.Context, spec *client.AgentContainerSpec, hasSpec bool, desiredHash string, obs Observed, beforeStart func() bool) client.AgentContainerObserved {
	switch Decide(hasSpec, desiredHash, obs) {
	case ActionNone:
		if hasSpec && obs.Running {
			m.markStarted()
		}
		return m.report(hasSpec, desiredHash, obs, nil)
	case ActionRemove:
		m.log.Info("removing unmanaged/orphan container", "name", m.name)
		if err := m.remove(ctx); err != nil {
			m.log.Error("container remove failed", "err", err)
			return m.errorReport("", err)
		}
		return client.AgentContainerObserved{ObservedState: client.ContainerAbsent}
	case ActionApply:
		m.log.Info("applying container spec", "name", m.name, "image", spec.Image, "hash", desiredHash)
		if err := m.apply(ctx, spec, desiredHash, beforeStart); err != nil {
			if errors.Is(err, errGateClosed) {
				m.log.Info("container start deferred", "name", m.name)
				return client.AgentContainerObserved{ObservedState: client.ContainerPulling, SpecHash: desiredHash}
			}
			m.log.Error("container apply failed", "err", err)
			return m.errorReport(desiredHash, err)
		}
		obs, err := m.observe(ctx)
		if err != nil {
			m.log.Warn("container inspect after run failed", "err", err)
			return client.AgentContainerObserved{ObservedState: client.ContainerRunning, SpecHash: desiredHash}
		}
		m.followRestarts(ctx, obs)
		return m.report(hasSpec, desiredHash, obs, nil)
	}
	return m.report(hasSpec, desiredHash, obs, nil)
}

func (m *Manager) report(hasSpec bool, desiredHash string, obs Observed, applyErr error) client.AgentContainerObserved {
	if applyErr != nil {
		return m.errorReport(desiredHash, applyErr)
	}
	if !hasSpec || !obs.Exists {
		return client.AgentContainerObserved{ObservedState: client.ContainerAbsent}
	}
	state := client.ContainerRunning
	if !obs.Running {
		state = client.ContainerError
	}
	return client.AgentContainerObserved{ObservedState: state, SpecHash: obs.SpecHash}
}

func (m *Manager) errorReport(hash string, err error) client.AgentContainerObserved {
	msg := fetch.Clip(err.Error(), maxError)
	return client.AgentContainerObserved{ObservedState: client.ContainerError, SpecHash: hash, LastError: &msg}
}

func (m *Manager) observe(ctx context.Context) (Observed, error) {
	out, err := m.exec.Run(ctx, dockerTimeout, "docker", "inspect", m.name,
		"--format", "{{.State.Running}}|{{index .Config.Labels \""+labelSpecHash+"\"}}|{{.Id}}|{{.RestartCount}}|{{.State.FinishedAt}}|{{.State.Paused}}")
	if err != nil {
		if isNotFound(err) {
			return Observed{}, nil
		}
		return Observed{}, err
	}
	parts := strings.SplitN(strings.TrimSpace(out), "|", 6)
	obs := Observed{Exists: true}
	if len(parts) > 0 {
		obs.Running = strings.TrimSpace(parts[0]) == "true"
	}
	if len(parts) > 1 {
		hash := strings.TrimSpace(parts[1])
		if hash != "<no value>" {
			obs.SpecHash = hash
		}
	}
	if len(parts) > 5 {
		obs.Paused = strings.TrimSpace(parts[5]) == "true"
	}
	if len(parts) > 4 {
		obs.ID = strings.TrimSpace(parts[2])
		obs.Restarts, _ = strconv.Atoi(strings.TrimSpace(parts[3]))
		obs.FinishedAt, _ = time.Parse(time.RFC3339Nano, strings.TrimSpace(parts[4]))
	}
	return obs, nil
}

func (m *Manager) remove(ctx context.Context) error {
	_, err := m.exec.Run(ctx, dockerTimeout+5*time.Second, "docker", "rm", "-f", m.name)
	if err != nil && isNotFound(err) {
		return nil
	}
	return err
}

var errGateClosed = errors.New("container start gate closed")

func (m *Manager) apply(ctx context.Context, spec *client.AgentContainerSpec, hash string, beforeStart func() bool) error {
	for _, v := range spec.Volumes {
		if v.Host == "" {
			continue
		}
		if err := os.MkdirAll(v.Host, 0o777); err != nil {
			return fmt.Errorf("mkdir volume %s: %w", v.Host, err)
		}
	}

	m.emit(ctx, client.AgentContainerObserved{ObservedState: client.ContainerPulling, SpecHash: hash})

	pullCtx, cancel := context.WithTimeout(ctx, pullTimeout)
	defer cancel()
	var lastLayers int
	var lastReport time.Time
	onProgress := func(pp PullProgress) {
		now := time.Now()
		if pp.LayersDone != lastLayers || now.Sub(lastReport) >= reportThrottle {
			lastLayers = pp.LayersDone
			lastReport = now
			pct := pp.Percent
			detail := fmt.Sprintf("%d/%d", pp.LayersDone, pp.LayersTotal)
			m.emit(ctx, client.AgentContainerObserved{
				ObservedState: client.ContainerPulling,
				Progress:      &pct,
				Detail:        &detail,
				SpecHash:      hash,
			})
		}
	}
	if err := m.puller.Pull(pullCtx, spec.Image, onProgress); err != nil {
		return fmt.Errorf("pull %s: %w", spec.Image, err)
	}

	if beforeStart != nil && !beforeStart() {
		return errGateClosed
	}

	if err := m.remove(ctx); err != nil {
		return fmt.Errorf("remove old: %w", err)
	}

	m.emit(ctx, client.AgentContainerObserved{ObservedState: client.ContainerStarting, SpecHash: hash})

	args := m.runArgs(spec, hash)
	if _, err := m.exec.Run(ctx, runTimeout, "docker", args...); err != nil {
		return fmt.Errorf("run: %w", err)
	}
	m.markStarted()

	m.emit(ctx, client.AgentContainerObserved{ObservedState: client.ContainerRunning, SpecHash: hash})
	return nil
}

func (m *Manager) runArgs(spec *client.AgentContainerSpec, hash string) []string {
	args := []string{
		"run", "-d",
		"--name", m.name,
		"--init",
		"--restart", "unless-stopped",
		"--network", "host",
		"--label", labelManaged + "=true",
		"--label", labelSpecHash + "=" + hash,
	}
	if spec.GPU {
		args = append(args, "--gpus", "all")
	}
	if spec.ShmSizeGB != nil && *spec.ShmSizeGB > 0 {
		args = append(args, "--shm-size="+strconv.FormatFloat(*spec.ShmSizeGB, 'g', -1, 64)+"g")
	} else {
		args = append(args, "--ipc=host")
	}
	for _, v := range spec.Volumes {
		if v.Host == "" || v.Container == "" {
			continue
		}
		args = append(args, "-v", v.Host+":"+v.Container+":rw,rslave")
	}
	for _, k := range sortedKeys(spec.Env) {
		args = append(args, "-e", k+"="+spec.Env[k])
	}
	args = append(args, spec.Image)
	if spec.RunCommand != nil && strings.TrimSpace(*spec.RunCommand) != "" {
		args = append(args, "sh", "-c", *spec.RunCommand)
	}
	return args
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func isNotFound(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, inspectNoExit) || strings.Contains(s, inspectNotFound)
}

func (m *Manager) Restart(ctx context.Context) error {
	_, err := m.exec.Run(ctx, restartTimeout, "docker", "restart", "-t", "30", m.name)
	return err
}

func (m *Manager) Pause(ctx context.Context) error {
	_, err := m.exec.Run(ctx, pauseTimeout, "docker", "pause", m.name)
	return ignoring(err, containerMissing, notRunning)
}

func (m *Manager) Resume(ctx context.Context) error {
	_, err := m.exec.Run(ctx, pauseTimeout, "docker", "unpause", m.name)
	return ignoring(err, containerMissing, notRunning, notPaused)
}

func ignoring(err error, texts ...string) error {
	if err == nil {
		return nil
	}
	for _, text := range texts {
		if strings.Contains(err.Error(), text) {
			return nil
		}
	}
	return err
}
