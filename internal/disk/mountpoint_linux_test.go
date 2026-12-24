package disk

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/bogdanaks/yougpu-agent/internal/system"
)

func newRealChattrManager(t *testing.T) (*Manager, *fakeSystemd) {
	t.Helper()
	probe := t.TempDir()
	if out, err := exec.Command("chattr", "+i", probe).CombinedOutput(); err != nil {
		t.Skipf("needs root and a file system with chattr: %v: %s", err, out)
	}
	if err := exec.Command("chattr", "-i", probe).Run(); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	sd := newFakeSystemd()
	m := NewManager(sd, system.NewExecutor(log), &fakeKeys{}, log)
	m.SetUnitsDir(t.TempDir())
	m.SetRcloneConfigPath(filepath.Join(t.TempDir(), "rclone.conf"))
	m.settle = 0
	return m, sd
}

func unprotectAfter(t *testing.T, path string) {
	t.Helper()
	t.Cleanup(func() { _ = exec.Command("chattr", "-i", path).Run() })
}

func TestNothingIsWrittenPastTheDiskWhileItIsDown(t *testing.T) {
	m, _ := newRealChattrManager(t)
	spec := diskSpec(t, "abc")
	unprotectAfter(t, spec.MountPath)
	if err := m.Mount(context.Background(), spec); err != nil {
		t.Fatalf("mount: %v", err)
	}

	if err := os.WriteFile(filepath.Join(spec.MountPath, "a.png"), []byte("image"), 0o644); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("write past the disk: %v, want EPERM", err)
	}
	if err := os.MkdirAll(filepath.Join(spec.MountPath, "outputs"), 0o755); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("mkdir past the disk: %v, want EPERM", err)
	}
}

func TestProtectedFolderIsMountedAgain(t *testing.T) {
	m, sd := newRealChattrManager(t)
	spec := diskSpec(t, "abc")
	unprotectAfter(t, spec.MountPath)
	for range 2 {
		if err := m.Mount(context.Background(), spec); err != nil {
			t.Fatalf("mount: %v", err)
		}
		delete(sd.active, "storage-mount-abc.service")
	}
	if dirs := strayDirs(t, spec.MountPath); len(dirs) > 0 {
		t.Fatalf("unexpected folders: %v", dirs)
	}
}

func TestFilesOfAnUnprotectedFolderSurviveTheMount(t *testing.T) {
	m, _ := newRealChattrManager(t)
	spec := diskSpec(t, "abc")
	unprotectAfter(t, spec.MountPath)
	if err := os.MkdirAll(spec.MountPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(spec.MountPath, "a.png"), []byte("image"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := m.Mount(context.Background(), spec); err != nil {
		t.Fatalf("mount: %v", err)
	}

	dirs := strayDirs(t, spec.MountPath)
	if len(dirs) != 1 {
		t.Fatalf("want one folder with the files set aside, got %v", dirs)
	}
	if err := os.WriteFile(filepath.Join(dirs[0], "b.png"), nil, 0o644); err != nil {
		t.Fatalf("files set aside must stay writable: %v", err)
	}
	if err := os.WriteFile(filepath.Join(spec.MountPath, "b.png"), nil, 0o644); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("write past the disk: %v, want EPERM", err)
	}
}
