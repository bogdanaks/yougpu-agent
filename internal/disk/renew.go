package disk

import (
	"context"
	"fmt"
	"time"

	"github.com/bogdanaks/yougpu-agent/internal/client"
)

const (
	renewBefore      = 5 * 24 * time.Hour
	renewDeadline    = 24 * time.Hour
	remountStopLimit = 5 * time.Minute
)

type Freezer interface {
	Pause(ctx context.Context) error
	Resume(ctx context.Context) error
}

func (m *Manager) RenewKey(ctx context.Context, spec client.AgentDiskSpec, app Freezer) (bool, error) {
	if m.direct {
		return false, nil
	}
	left, temporary, err := m.keyLeft(spec.ID)
	if err != nil {
		return false, fmt.Errorf("read rclone config: %w", err)
	}
	if !temporary || left > renewBefore {
		return false, nil
	}
	if !m.keyRetryDue(spec.ID) {
		return false, m.renewError(spec.ID)
	}
	if left > renewDeadline {
		if reason := m.busy(ctx, spec); reason != "" {
			m.log.Debug("storage key expires soon, waiting for a quiet moment", "id", spec.ID, "left", left.String(), "reason", reason)
			return false, nil
		}
	}
	m.log.Info("storage key expires soon, remounting the disk with a new one", "id", spec.ID, "left", left.String())
	err = m.remountWithNewKey(ctx, spec, app)
	m.mu.Lock()
	m.renewErrs[spec.ID] = err
	m.mu.Unlock()
	return err == nil, err
}

func (m *Manager) renewError(driveID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.renewErrs[driveID]
}

func (m *Manager) busy(ctx context.Context, spec client.AgentDiskSpec) string {
	up, err := m.Uploads(ctx, spec.ID)
	if err != nil {
		return err.Error()
	}
	if up.Pending() > 0 {
		return "uploads pending"
	}
	open, err := diskInUse(m.procDir, spec.MountPath)
	if err != nil {
		return err.Error()
	}
	if open {
		return "files open"
	}
	return ""
}

func (m *Manager) remountWithNewKey(ctx context.Context, spec client.AgentDiskSpec, app Freezer) error {
	old, err := m.remote(spec.ID)
	if err != nil {
		return fmt.Errorf("read rclone config: %w", err)
	}
	if err := m.renewRemote(ctx, spec.ID); err != nil {
		return err
	}

	ctx = context.WithoutCancel(ctx)
	if app != nil {
		if err := app.Pause(ctx); err != nil {
			m.log.Warn("app is not paused, remounting under it", "id", spec.ID, "err", err)
		}
		defer func() {
			if err := app.Resume(ctx); err != nil {
				m.log.Error("app is not resumed after the remount", "id", spec.ID, "err", err)
			}
		}()
	}

	stopCtx, cancel := context.WithTimeout(ctx, remountStopLimit)
	defer cancel()
	if err := m.systemd.Stop(stopCtx, unitNameFor(spec.ID)); err != nil {
		if berr := m.storeRemote(*old); berr != nil {
			m.log.Error("old storage key is not restored", "id", spec.ID, "err", berr)
		}
		return fmt.Errorf("stop %s: %w", unitNameFor(spec.ID), err)
	}
	return m.Mount(ctx, spec)
}
