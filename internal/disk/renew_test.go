package disk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bogdanaks/yougpu-agent/internal/client"
)

const (
	idleUploads = `{"diskCache":{"uploadsInProgress":0,"uploadsQueued":0}}`
	busyUploads = `{"diskCache":{"uploadsInProgress":1,"uploadsQueued":3}}`
)

type fakeApp struct {
	sd        *fakeSystemd
	pauseErr  error
	onPause   func()
	resumeCtx error
}

func (f *fakeApp) Pause(context.Context) error {
	f.sd.record("pause")
	if f.onPause != nil {
		f.onPause()
	}
	return f.pauseErr
}

func (f *fakeApp) Resume(ctx context.Context) error {
	f.sd.record("resume")
	f.resumeCtx = ctx.Err()
	return nil
}

type renewRig struct {
	m    *Manager
	sd   *fakeSystemd
	keys *fakeKeys
	clk  *testClock
	app  *fakeApp
	spec client.AgentDiskSpec
	proc *fakeProc
	logs *bytes.Buffer
}

func newRenewRig(t *testing.T, uploads string) *renewRig {
	t.Helper()
	m, sd, _ := newTestManager(t)
	r := &renewRig{
		m:    m,
		sd:   sd,
		keys: keysOf(m),
		clk:  &testClock{at: time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)},
		app:  &fakeApp{sd: sd},
		spec: diskSpec(t, "d1"),
		logs: &bytes.Buffer{},
	}
	m.now = r.clk.now
	m.log = slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	r.keys.clk, r.keys.life = r.clk, 30*24*time.Hour
	r.proc = newFakeProc(t, r.spec.MountPath)
	m.procDir = r.proc.dir
	if err := m.Mount(context.Background(), r.spec); err != nil {
		t.Fatal(err)
	}
	withRc(t, m, "d1", rcStats(uploads, `{}`))
	r.forget()
	return r
}

func (r *renewRig) forget() {
	r.sd.mu.Lock()
	r.sd.calls = nil
	r.sd.mu.Unlock()
}

func (r *renewRig) steps() []string {
	r.sd.mu.Lock()
	defer r.sd.mu.Unlock()
	var out []string
	for _, c := range r.sd.calls {
		if c == "pause" || c == "resume" || strings.HasPrefix(c, "stop:") || strings.HasPrefix(c, "start:") {
			out = append(out, strings.TrimSuffix(strings.Replace(c, "storage-mount-", "", 1), ".service"))
		}
	}
	return out
}

func (r *renewRig) renew(t *testing.T) (bool, error) {
	t.Helper()
	return r.m.RenewKey(context.Background(), r.spec, r.app)
}

func (r *renewRig) key(t *testing.T) string { return remoteOf(t, r.m, "d1")["access_key_id"] }

var fullRemount = []string{"pause", "stop:d1", "start:d1", "resume"}

func TestTemporaryKeyIsWrittenWithItsToken(t *testing.T) {
	r := newRenewRig(t, idleUploads)

	remote := remoteOf(t, r.m, "d1")
	if remote["session_token"] != "TOKEN-d1-1" || remote["no_check_bucket"] != "true" {
		t.Fatalf("remote %v\n%s", remote, rcloneConf(t, r.m))
	}
}

func TestPermanentKeyIsNeverRenewed(t *testing.T) {
	r := newRenewRig(t, idleUploads)
	r.keys.life = 0
	if err := r.m.renewRemote(context.Background(), "d1"); err != nil {
		t.Fatal(err)
	}
	remote := remoteOf(t, r.m, "d1")
	if _, ok := remote["session_token"]; ok || remote["no_check_bucket"] != "true" {
		t.Fatalf("permanent key: %v", remote)
	}
	asked := len(r.keys.requests())

	r.clk.add(365 * 24 * time.Hour)
	remounted, err := r.renew(t)

	if remounted || err != nil || len(r.steps()) != 0 || len(r.keys.requests()) != asked {
		t.Fatalf("remounted=%v err=%v steps=%v asked=%v", remounted, err, r.steps(), r.keys.requests())
	}
}

func TestMalformedSessionTokenIsRefused(t *testing.T) {
	m, _, _ := newTestManager(t)
	expires := time.Now().Add(time.Hour)
	err := m.putRemote("d1", &client.StorageCredentials{
		Endpoint: "https://s3", AccessKey: "AK", SecretKey: "SK", SessionToken: "a\nendpoint = https://evil", ExpiresAt: &expires,
	})
	if err == nil || remoteOf(t, m, "d1") != nil {
		t.Fatalf("token with a line break accepted: %v\n%s", err, rcloneConf(t, m))
	}
}

func TestKeyFarFromExpiryIsLeftAlone(t *testing.T) {
	r := newRenewRig(t, idleUploads)
	r.clk.add(24 * 24 * time.Hour)

	remounted, err := r.renew(t)

	if remounted || err != nil || len(r.steps()) != 0 || len(r.keys.requests()) != 1 {
		t.Fatalf("remounted=%v err=%v steps=%v asked=%v", remounted, err, r.steps(), r.keys.requests())
	}
}

func TestIdleDiskIsRemountedFiveDaysBeforeExpiry(t *testing.T) {
	r := newRenewRig(t, idleUploads)
	r.clk.add(26 * 24 * time.Hour)
	atStart := ""
	r.sd.startCheck = func() error {
		atStart = r.key(t)
		return nil
	}

	remounted, err := r.renew(t)

	if err != nil || !remounted {
		t.Fatalf("remounted=%v err=%v", remounted, err)
	}
	if got := r.steps(); !slices.Equal(got, fullRemount) {
		t.Fatalf("steps %v, want %v", got, fullRemount)
	}
	if atStart != "AK-d1-2" {
		t.Fatalf("rclone started with key %q, want the new one", atStart)
	}

	r.forget()
	r.clk.add(time.Hour)
	if remounted, err := r.renew(t); remounted || err != nil || len(r.steps()) != 0 {
		t.Fatalf("remounted again: %v %v %v", remounted, err, r.steps())
	}
}

func TestBusyDiskWaitsForAQuietMoment(t *testing.T) {
	cases := map[string]func(*testing.T, *renewRig){
		"uploads pending": func(t *testing.T, r *renewRig) { withRc(t, r.m, "d1", rcStats(busyUploads, `{}`)) },
		"uploads unknown": func(t *testing.T, r *renewRig) { writeRcEnv(t, r.m, "d1", "127.0.0.1:1", "u", "p") },
		"file open":       func(_ *testing.T, r *renewRig) { r.proc.open("77") },
		"mount not seen":  func(_ *testing.T, r *renewRig) { r.proc.forgetMount() },
	}
	for name, prepare := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRenewRig(t, idleUploads)
			prepare(t, r)
			r.clk.add(26 * 24 * time.Hour)

			remounted, err := r.renew(t)
			if remounted || err != nil || len(r.steps()) != 0 || len(r.keys.requests()) != 1 {
				t.Fatalf("busy disk touched: remounted=%v err=%v steps=%v asked=%v", remounted, err, r.steps(), r.keys.requests())
			}

			r.clk.add(3*24*time.Hour + time.Hour)
			remounted, err = r.renew(t)
			if !remounted || err != nil || !slices.Equal(r.steps(), fullRemount) {
				t.Fatalf("a day before expiry the disk must be remounted anyway: remounted=%v err=%v steps=%v", remounted, err, r.steps())
			}
		})
	}
}

func TestRefusedKeyLeavesTheMountAlone(t *testing.T) {
	r := newRenewRig(t, idleUploads)
	r.keys.err = &client.HTTPError{Status: 502, Body: "bad gateway"}
	r.clk.add(26 * 24 * time.Hour)

	for range 3 {
		remounted, err := r.renew(t)
		if remounted || len(r.steps()) != 0 {
			t.Fatalf("disk touched without a new key: %v", r.steps())
		}
		if err == nil || !strings.Contains(err.Error(), "502") {
			t.Fatalf("refusal hidden between the attempts: %v", err)
		}
		r.clk.add(time.Minute)
	}
	if got := len(r.keys.requests()); got != 2 {
		t.Fatalf("backend asked %d times, want one per ten minutes after the mount", got)
	}

	r.keys.err = nil
	r.clk.add(10 * time.Minute)
	if remounted, err := r.renew(t); !remounted || err != nil {
		t.Fatalf("remounted=%v err=%v", remounted, err)
	}
}

func TestFailedStopPutsTheOldKeyBack(t *testing.T) {
	r := newRenewRig(t, idleUploads)
	r.clk.add(26 * 24 * time.Hour)
	r.sd.stopErr = errors.New("stop timed out")

	_, err := r.renew(t)

	if err == nil || !strings.Contains(err.Error(), "stop timed out") {
		t.Fatalf("got %v", err)
	}
	if r.key(t) != "AK-d1-1" {
		t.Fatalf("rclone still runs with the old key, config has %s", r.key(t))
	}
	if got := r.steps(); !slices.Equal(got, []string{"pause", "stop:d1", "resume"}) {
		t.Fatalf("steps %v", got)
	}

	r.sd.stopErr = nil
	r.clk.add(10 * time.Minute)
	if remounted, err := r.renew(t); !remounted || err != nil || r.key(t) == "AK-d1-1" {
		t.Fatalf("must retry later: remounted=%v err=%v key=%s", remounted, err, r.key(t))
	}
}

func TestFailedStartStillResumesTheApp(t *testing.T) {
	r := newRenewRig(t, idleUploads)
	r.clk.add(26 * 24 * time.Hour)
	r.sd.startErr = errors.New("unit failed")

	remounted, err := r.renew(t)

	if remounted || err == nil {
		t.Fatalf("remounted=%v err=%v", remounted, err)
	}
	if steps := r.steps(); steps[len(steps)-1] != "resume" {
		t.Fatalf("app left frozen: %v", steps)
	}
}

func TestStartedRemountIsFinishedDespiteCancellation(t *testing.T) {
	r := newRenewRig(t, idleUploads)
	r.clk.add(26 * 24 * time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.app.onPause = cancel

	remounted, err := r.m.RenewKey(ctx, r.spec, r.app)

	if !remounted || err != nil || !slices.Equal(r.steps(), fullRemount) || r.app.resumeCtx != nil {
		t.Fatalf("remounted=%v err=%v steps=%v resume ctx=%v", remounted, err, r.steps(), r.app.resumeCtx)
	}
}

func TestRemountGoesOnWhenTheAppCannotBePaused(t *testing.T) {
	r := newRenewRig(t, idleUploads)
	r.clk.add(26 * 24 * time.Hour)
	r.app.pauseErr = errors.New("docker не отвечает")

	if remounted, err := r.renew(t); !remounted || err != nil {
		t.Fatalf("remounted=%v err=%v", remounted, err)
	}

	r2 := newRenewRig(t, idleUploads)
	r2.clk.add(26 * 24 * time.Hour)
	if remounted, err := r2.m.RenewKey(context.Background(), r2.spec, nil); !remounted || err != nil {
		t.Fatalf("without an app: remounted=%v err=%v", remounted, err)
	}
}

func TestMountAsksNewKeyWhenTheSavedOneIsExpiring(t *testing.T) {
	r := newRenewRig(t, idleUploads)
	r.sd.mu.Lock()
	delete(r.sd.active, "storage-mount-d1.service")
	r.sd.mu.Unlock()

	r.clk.add(26 * 24 * time.Hour)
	r.keys.err = errors.New("backend is down")
	if err := r.m.Mount(context.Background(), r.spec); err != nil || r.key(t) != "AK-d1-1" {
		t.Fatalf("a key with days left must still mount the disk: err=%v key=%s", err, r.key(t))
	}

	r.clk.add(5 * 24 * time.Hour)
	if err := r.m.Mount(context.Background(), r.spec); err == nil {
		t.Fatal("expired key used")
	}

	r.keys.err = nil
	if err := r.m.Mount(context.Background(), r.spec); err != nil || r.key(t) == "AK-d1-1" {
		t.Fatalf("err=%v key=%s", err, r.key(t))
	}
}

func TestKeysDoNotReachTheLog(t *testing.T) {
	r := newRenewRig(t, idleUploads)
	r.clk.add(26 * 24 * time.Hour)
	if remounted, err := r.renew(t); !remounted || err != nil {
		t.Fatalf("remounted=%v err=%v", remounted, err)
	}

	logs := r.logs.String()
	if !strings.Contains(logs, "storage key written") {
		t.Fatalf("log is not captured:\n%s", logs)
	}
	for _, secret := range []string{"TOKEN-d1", "SK-d1"} {
		if strings.Contains(logs, secret) {
			t.Fatalf("%s in the log:\n%s", secret, logs)
		}
	}
}

func TestLargeObjectsAreCopiedInParts(t *testing.T) {
	m, _, tmp := newTestManager(t)
	if err := m.Mount(context.Background(), diskSpec(t, "abc")); err != nil {
		t.Fatal(err)
	}
	if got := flagValue(t, unitBody(t, tmp, "abc"), "--s3-copy-cutoff"); got != "256M" {
		t.Fatalf("--s3-copy-cutoff %q: rename of a large file runs as a single slow copy", got)
	}
}

type fakeProc struct {
	t     *testing.T
	dir   string
	point string
}

func newFakeProc(t *testing.T, point string) *fakeProc {
	t.Helper()
	p := &fakeProc{t: t, dir: t.TempDir(), point: point}
	p.write("self/mountinfo", "22 1 8:1 / / rw - ext4 /dev/sda1 rw\n"+
		"90 22 0:300 / "+strings.ReplaceAll(point, " ", `\040`)+" rw - fuse.rclone disk rw\n")
	p.process("1", "22 1 8:1 / / rw - ext4 /dev/sda1 rw\n90 22 0:300 / /mnt rw - fuse.rclone disk rw\n", "/")
	p.write("1/fdinfo/3", "pos:\t0\nflags:\t02\nmnt_id:\t22\n")
	p.write("1/maps", "7f00-7f01 r-xp 00000000 08:01 1234 /usr/lib/libc.so\n7f02-7f03 rw-p 00000000 00:00 0\n")
	return p
}

func (p *fakeProc) write(name, body string) {
	p.t.Helper()
	path := filepath.Join(p.dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		p.t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		p.t.Fatal(err)
	}
}

func (p *fakeProc) process(pid, mounts, cwd string) {
	p.t.Helper()
	p.write(pid+"/mountinfo", mounts)
	if err := os.Symlink(cwd, filepath.Join(p.dir, pid, "cwd")); err != nil {
		p.t.Fatal(err)
	}
}

const containerMounts = "500 499 0:55 / / rw - overlay overlay rw\n512 500 0:300 / /workspace/storage/my\\040disk rw - fuse.rclone disk rw\n"

func (p *fakeProc) open(pid string) {
	p.process(pid, containerMounts, "/")
	p.write(pid+"/fdinfo/9", "pos:\t0\nflags:\t0100000\nmnt_id:\t512\nino:\t7\n")
}

func (p *fakeProc) forgetMount() { p.write("self/mountinfo", "22 1 8:1 / / rw - ext4 /dev/sda1 rw\n") }

func TestDiskInUse(t *testing.T) {
	cases := map[string]struct {
		prepare func(*fakeProc)
		want    bool
	}{
		"nobody":                {func(*fakeProc) {}, false},
		"open file":             {func(p *fakeProc) { p.open("77") }, true},
		"file of another mount": {func(p *fakeProc) { p.process("77", containerMounts, "/"); p.write("77/fdinfo/9", "mnt_id:\t500\n") }, false},
		"mapped file": {func(p *fakeProc) {
			p.process("77", containerMounts, "/")
			p.write("77/maps", fmt.Sprintf("7f00-7f01 r--s 00000000 %02x:%02x 99 /workspace/storage/my disk/model.safetensors\n", 0, 300))
		}, true},
		"working directory":    {func(p *fakeProc) { p.process("77", containerMounts, "/workspace/storage/my disk/project") }, true},
		"similar directory":    {func(p *fakeProc) { p.process("77", containerMounts, "/workspace/storage/my disk 2") }, false},
		"process already gone": {func(p *fakeProc) { _ = os.MkdirAll(filepath.Join(p.dir, "77"), 0o755) }, false},
		"not a process":        {func(p *fakeProc) { p.write("sys/fdinfo/1", "mnt_id:\t90\n") }, false},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			p := newFakeProc(t, "/workspace/storage/my disk")
			c.prepare(p)
			got, err := diskInUse(p.dir, p.point)
			if err != nil || got != c.want {
				t.Fatalf("in use = %v, %v; want %v", got, err, c.want)
			}
		})
	}
}
