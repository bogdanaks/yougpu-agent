package disk

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

const (
	mountPathMode  = 0o777
	chattrTimeout  = 5 * time.Second
	strayDirLayout = "20060102-150405"
)

func (m *Manager) prepareMountPath(ctx context.Context, path string) error {
	if err := os.MkdirAll(path, mountPathMode); err != nil {
		return fmt.Errorf("mkdir mount path: %w", err)
	}
	mounted, err := isMountPoint(path)
	if err != nil {
		return fmt.Errorf("stat mount path: %w", err)
	}
	if mounted {
		return nil
	}
	if err := m.protectMountPath(ctx, path); err != nil {
		return err
	}
	stray, err := os.ReadDir(path)
	if err != nil {
		return fmt.Errorf("read mount path: %w", err)
	}
	if len(stray) == 0 {
		return nil
	}
	return m.setAside(ctx, path, len(stray))
}

func (m *Manager) protectMountPath(ctx context.Context, path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("stat mount path: %w", err)
	}
	if info.Mode().Perm() != mountPathMode {
		if err := os.Chmod(path, mountPathMode); err != nil {
			return fmt.Errorf("chmod mount path: %w", err)
		}
	}
	if _, err := m.exec.Run(ctx, chattrTimeout, "chattr", "+i", path); err != nil {
		m.log.Warn("mount path is not protected, files may be written past the disk while it is down", "path", path, "err", err)
	}
	return nil
}

func (m *Manager) setAside(ctx context.Context, path string, count int) error {
	if _, err := m.exec.Run(ctx, chattrTimeout, "chattr", "-i", path); err != nil {
		m.log.Debug("chattr -i returned error", "path", path, "err", err)
	}
	aside := path + "-local-" + m.now().UTC().Format(strayDirLayout)
	if err := os.Rename(path, aside); err != nil {
		return fmt.Errorf("set aside files written past the disk: %w", err)
	}
	m.log.Warn("files were written past the disk, moved them next to it", "path", path, "aside", aside, "entries", count)
	if err := os.MkdirAll(path, mountPathMode); err != nil {
		return fmt.Errorf("mkdir mount path: %w", err)
	}
	return m.protectMountPath(ctx, path)
}

func isMountPoint(path string) (bool, error) {
	var self, parent syscall.Stat_t
	if err := syscall.Stat(path, &self); err != nil {
		return false, err
	}
	if err := syscall.Stat(filepath.Dir(path), &parent); err != nil {
		return false, err
	}
	return self.Dev != parent.Dev, nil
}
