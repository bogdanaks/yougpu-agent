package container

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bogdanaks/yougpu-agent/internal/client"
)

const crashedAt = "2026-12-23T21:39:25.384909298Z"

type dockerExec struct {
	id          string
	count       int
	finished    string
	events      string
	eventsErr   error
	eventsCalls [][]string
}

func (d *dockerExec) Run(_ context.Context, _ time.Duration, _ string, args ...string) (string, error) {
	switch args[0] {
	case "inspect":
		finished := d.finished
		if finished == "" {
			finished = "0001-01-01T00:00:00Z"
		}
		return fmt.Sprintf("true|%s|%s|%d|%s\n", SpecHash(sampleSpec()), d.id, d.count, finished), nil
	case "events":
		d.eventsCalls = append(d.eventsCalls, args)
		return d.events, d.eventsErr
	}
	return "", nil
}

func (d *dockerExec) crash(events string) {
	d.count++
	d.finished = crashedAt
	d.events = events
}

func observeCrash(t *testing.T, m *Manager) *client.AgentContainerCrash {
	t.Helper()
	obs := m.Reconcile(context.Background(), sampleSpec(), nil)
	if obs.ObservedState != client.ContainerRunning {
		t.Fatalf("state = %s, want running", obs.ObservedState)
	}
	return obs.Crash
}

func TestCrashReportsOutOfMemory(t *testing.T) {
	d := &dockerExec{id: "abc"}
	m := NewManager(d, nil, t.TempDir(), testLogger())
	if c := observeCrash(t, m); c != nil {
		t.Fatalf("no crash yet, got %+v", c)
	}

	d.crash("oom \ndie 137\n")
	c := observeCrash(t, m)
	if c == nil {
		t.Fatal("crash is not reported")
	}
	if c.Count != 1 || c.ExitCode == nil || *c.ExitCode != 137 || !c.OutOfMemory || c.At != "2026-12-23T21:39:25.384Z" {
		t.Errorf("crash = %+v exit=%v", c, c.ExitCode)
	}
	joined := strings.Join(d.eventsCalls[0], " ")
	for _, want := range []string{"--since 1798061955", "--until 1798061967", "container=abc", "event=die", "event=oom", "event=start"} {
		if !strings.Contains(joined, want) {
			t.Errorf("events call lacks %q: %s", want, joined)
		}
	}
}

func TestCrashReason(t *testing.T) {
	cases := []struct {
		name, events string
		crash, oom   bool
	}{
		{"segfault", "die 139\n", true, false},
		{"killed by hand", "die 137\n", true, false},
		{"python error after a child was killed for memory", "oom \ndie 1\n", true, false},
		{"stopped on request", "die 143\n", false, false},
		{"interrupted", "die 130\n", false, false},
		{"left by itself", "die 0\n", false, false},
		{"last of several", "die 139\nstart \noom \ndie 137\nstart \n", true, true},
		{"memory event after the exit", "die 137\noom \nstart \n", true, true},
		{"memory ran out in the run before", "oom \ndie 137\nstart \ndie 139\nstart \n", true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := &dockerExec{id: "abc"}
			m := NewManager(d, nil, t.TempDir(), testLogger())
			observeCrash(t, m)
			d.crash(tc.events)
			c := observeCrash(t, m)
			if (c != nil) != tc.crash {
				t.Fatalf("crash = %+v, want reported=%v", c, tc.crash)
			}
			if c != nil && c.OutOfMemory != tc.oom {
				t.Errorf("out of memory = %v, want %v", c.OutOfMemory, tc.oom)
			}
		})
	}
}

func TestCrashStaysInReportsWithoutAskingDockerAgain(t *testing.T) {
	d := &dockerExec{id: "abc"}
	m := NewManager(d, nil, t.TempDir(), testLogger())
	observeCrash(t, m)
	d.crash("die 139\n")
	first := observeCrash(t, m)
	second := observeCrash(t, m)
	if first == nil || second == nil || *first != *second {
		t.Errorf("first = %+v, second = %+v", first, second)
	}
	if len(d.eventsCalls) != 1 {
		t.Errorf("events asked %d times, want 1", len(d.eventsCalls))
	}
}

func TestRestartByHandIsNotCrash(t *testing.T) {
	d := &dockerExec{id: "abc", count: 2}
	m := NewManager(d, nil, t.TempDir(), testLogger())
	observeCrash(t, m)

	d.count, d.finished = 0, crashedAt
	if c := observeCrash(t, m); c != nil {
		t.Fatalf("docker restart resets the counter, got %+v", c)
	}
	d.crash("die 139\n")
	if c := observeCrash(t, m); c == nil || c.Count != 1 {
		t.Errorf("crash after a restart by hand = %+v", c)
	}
}

func TestCrashIsJudgedAcrossAgentRestart(t *testing.T) {
	dir := t.TempDir()
	d := &dockerExec{id: "abc"}
	observeCrash(t, NewManager(d, nil, dir, testLogger()))

	d.crash("oom \ndie 137\n")
	if c := observeCrash(t, NewManager(d, nil, dir, testLogger())); c == nil || !c.OutOfMemory {
		t.Errorf("crash while the agent was down = %+v", c)
	}
	if c := observeCrash(t, NewManager(d, nil, dir, testLogger())); c != nil {
		t.Errorf("crash reported before the agent restart came again: %+v", c)
	}
}

func TestUnknownContainerStartsFromItsCounter(t *testing.T) {
	d := &dockerExec{id: "abc", count: 3, finished: crashedAt, events: "die 139\n"}
	m := NewManager(d, nil, t.TempDir(), testLogger())
	if c := observeCrash(t, m); c != nil {
		t.Errorf("restarts before the first look are not ours to report, got %+v", c)
	}
	d.id = "def"
	if c := observeCrash(t, m); c != nil {
		t.Errorf("another container starts over, got %+v", c)
	}
}

func TestCrashWithoutDockerEvents(t *testing.T) {
	d := &dockerExec{id: "abc"}
	m := NewManager(d, nil, t.TempDir(), testLogger())
	observeCrash(t, m)
	d.crash("")
	d.eventsErr = errors.New("docker silent")
	c := observeCrash(t, m)
	if c == nil || c.ExitCode != nil || c.OutOfMemory {
		t.Errorf("crash = %+v, want one without a reason", c)
	}
}
