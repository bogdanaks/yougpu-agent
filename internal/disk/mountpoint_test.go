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
)

func strayDirs(t *testing.T, mountPath string) []string {
	t.Helper()
	dirs, err := filepath.Glob(mountPath + "-local-*")
	if err != nil {
		t.Fatal(err)
	}
	return dirs
}

func TestMountProtectsTheFolderBeforeStartingRclone(t *testing.T) {
	m, sd, _, exec := newTestManagerExec(t)
	spec := diskSpec(t, "abc")
	sd.startCheck = func() error {
		if got, want := exec.all("chattr"), []string{"+i " + spec.MountPath}; !slices.Equal(got, want) {
			return fmt.Errorf("chattr calls before start: %q, want %q", got, want)
		}
		return nil
	}

	if err := m.Mount(context.Background(), spec); err != nil {
		t.Fatalf("mount: %v", err)
	}

	info, err := os.Stat(spec.MountPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o777 {
		t.Fatalf("mount path mode %o, want 777", info.Mode().Perm())
	}
}

func TestMountSetsFilesWrittenPastTheDiskAside(t *testing.T) {
	m, sd, _, exec := newTestManagerExec(t)
	spec := diskSpec(t, "abc")
	if err := os.MkdirAll(filepath.Join(spec.MountPath, "outputs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(spec.MountPath, "outputs", "a.png"), []byte("image"), 0o644); err != nil {
		t.Fatal(err)
	}
	sd.startCheck = func() error {
		left, err := os.ReadDir(spec.MountPath)
		if err != nil {
			return err
		}
		if len(left) > 0 {
			return errors.New("directory is not empty")
		}
		return nil
	}

	if err := m.Mount(context.Background(), spec); err != nil {
		t.Fatalf("files written past the disk must not block the mount: %v", err)
	}

	dirs := strayDirs(t, spec.MountPath)
	if len(dirs) != 1 {
		t.Fatalf("want one folder with the files set aside, got %v", dirs)
	}
	if body, err := os.ReadFile(filepath.Join(dirs[0], "outputs", "a.png")); err != nil || string(body) != "image" {
		t.Fatalf("file written past the disk is lost: %q, %v", body, err)
	}
	want := []string{"+i " + spec.MountPath, "-i " + spec.MountPath, "+i " + spec.MountPath}
	if got := exec.all("chattr"); !slices.Equal(got, want) {
		t.Fatalf("chattr calls %q, want %q", got, want)
	}
}

func TestMountOfAnEmptyFolderSetsNothingAside(t *testing.T) {
	m, _, _ := newTestManager(t)
	spec := diskSpec(t, "abc")
	for range 2 {
		if err := m.Mount(context.Background(), spec); err != nil {
			t.Fatalf("mount: %v", err)
		}
	}
	if dirs := strayDirs(t, spec.MountPath); len(dirs) > 0 {
		t.Fatalf("unexpected folders: %v", dirs)
	}
}

func TestMountWorksWhenTheFolderCannotBeProtected(t *testing.T) {
	m, sd, _, exec := newTestManagerExec(t)
	var logs bytes.Buffer
	m.log = slog.New(slog.NewTextHandler(&logs, nil))
	exec.fail = map[string]error{"chattr": errors.New("Operation not supported")}

	if err := m.Mount(context.Background(), diskSpec(t, "abc")); err != nil {
		t.Fatalf("mount: %v", err)
	}

	if !sd.called("start:storage-mount-abc.service") {
		t.Fatal("rclone not started")
	}
	if !strings.Contains(logs.String(), "Operation not supported") {
		t.Fatalf("missing protection must be visible in the log:\n%s", logs.String())
	}
}

func TestMountLeavesAMountedFolderAlone(t *testing.T) {
	m, _, _, exec := newTestManagerExec(t)
	spec := diskSpec(t, "abc")
	spec.MountPath = "/dev"

	if err := m.Mount(context.Background(), spec); err != nil {
		t.Fatalf("mount: %v", err)
	}

	if got := exec.all("chattr"); len(got) > 0 {
		t.Fatalf("a mounted disk must not be touched, chattr calls %q", got)
	}
}

func TestUnmountKeepsTheFolderProtected(t *testing.T) {
	m, _, _, exec := newTestManagerExec(t)
	spec := diskSpec(t, "abc")
	if err := m.Mount(context.Background(), spec); err != nil {
		t.Fatalf("mount: %v", err)
	}
	withRc(t, m, "abc", rcStats(`{"diskCache":{"uploadsInProgress":0,"uploadsQueued":0}}`, `{}`))

	if err := m.Unmount(context.Background(), "abc"); err != nil {
		t.Fatalf("unmount: %v", err)
	}

	if got, want := exec.all("chattr"), []string{"+i " + spec.MountPath}; !slices.Equal(got, want) {
		t.Fatalf("chattr calls %q, want %q", got, want)
	}
}
