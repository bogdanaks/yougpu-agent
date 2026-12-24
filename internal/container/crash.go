package container

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/bogdanaks/yougpu-agent/internal/client"
)

const (
	RestartsMarker  = "app_container_restarts"
	eventsBefore    = 10 * time.Second
	eventsAfter     = 2 * time.Second
	eventsTimeout   = dockerTimeout + eventsAfter
	crashTimeLayout = "2006-01-02T15:04:05.000Z"

	exitClean       = 0
	exitInterrupted = 130
	exitKilled      = 137
	exitTerminated  = 143
)

type restarts struct {
	id    string
	count int
}

type exit struct {
	died bool
	code int
	oom  bool
}

func (m *Manager) followRestarts(ctx context.Context, obs Observed) {
	if obs.ID == "" {
		return
	}
	now := restarts{id: obs.ID, count: obs.Restarts}
	before := m.knownRestarts()
	if now == before {
		return
	}
	m.saveRestarts(now)
	if before.id != now.id || now.count <= before.count {
		return
	}

	crash := &client.AgentContainerCrash{Count: now.count, At: obs.FinishedAt.UTC().Format(crashTimeLayout)}
	exitCode, outOfMemory, err := m.exitReason(ctx, obs)
	switch {
	case err != nil:
		m.log.Warn("container exit reason is unknown", "err", err)
	case exitCode == exitClean || exitCode == exitInterrupted || exitCode == exitTerminated:
		m.log.Info("container restarted after a requested exit", "exit_code", exitCode)
		return
	default:
		crash.ExitCode, crash.OutOfMemory = &exitCode, outOfMemory
	}
	m.log.Warn("container crashed and was restarted by docker", "count", now.count, "exit_code", exitCode, "out_of_memory", outOfMemory)
	m.crash = crash
}

func (m *Manager) exitReason(ctx context.Context, obs Observed) (int, bool, error) {
	out, err := m.exec.Run(ctx, eventsTimeout, "docker", "events",
		"--since", strconv.FormatInt(obs.FinishedAt.Add(-eventsBefore).Unix(), 10),
		"--until", strconv.FormatInt(obs.FinishedAt.Add(eventsAfter).Unix(), 10),
		"--filter", "container="+obs.ID,
		"--filter", "event=die",
		"--filter", "event=oom",
		"--filter", "event=start",
		"--format", `{{.Action}} {{index .Actor.Attributes "exitCode"}}`)
	if err != nil {
		return 0, false, err
	}
	var run, ended exit
	for _, line := range strings.Split(out, "\n") {
		action, code, _ := strings.Cut(strings.TrimSpace(line), " ")
		switch action {
		case "start":
			run = exit{}
		case "oom":
			run.oom = true
		case "die":
			n, err := strconv.Atoi(strings.TrimSpace(code))
			if err != nil {
				continue
			}
			run.died, run.code = true, n
		}
		if run.died {
			ended = run
		}
	}
	if !ended.died {
		return 0, false, fmt.Errorf("docker events have no exit of %s", obs.ID)
	}
	return ended.code, ended.oom && ended.code == exitKilled, nil
}

func (m *Manager) knownRestarts() restarts {
	if m.restarts.id != "" || m.stateDir == "" {
		return m.restarts
	}
	raw, err := os.ReadFile(filepath.Join(m.stateDir, RestartsMarker))
	if err != nil {
		return restarts{}
	}
	id, count, _ := strings.Cut(strings.TrimSpace(string(raw)), " ")
	n, err := strconv.Atoi(count)
	if err != nil {
		return restarts{}
	}
	return restarts{id: id, count: n}
}

func (m *Manager) saveRestarts(r restarts) {
	m.restarts = r
	if m.stateDir == "" {
		return
	}
	marker := filepath.Join(m.stateDir, RestartsMarker)
	if err := os.WriteFile(marker, []byte(r.id+" "+strconv.Itoa(r.count)), 0o644); err != nil {
		m.log.Warn("could not persist container restarts", "err", err)
	}
}
