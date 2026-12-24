package disk

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/bogdanaks/yougpu-agent/internal/client"
)

const expiresMark = "# expires_at = "

type confSection struct {
	name string
	body string
}

func remoteName(driveID string) string { return remotePrefix + driveID }

func (m *Manager) ensureRemote(ctx context.Context, driveID string) error {
	if !driveIDPattern.MatchString(driveID) {
		return fmt.Errorf("invalid drive id %q", driveID)
	}
	saved, err := m.remote(driveID)
	if err != nil {
		return fmt.Errorf("read rclone config: %w", err)
	}
	if saved == nil {
		return m.renewRemote(ctx, driveID)
	}
	left, temporary := m.timeLeft(*saved)
	if !temporary || left > renewBefore {
		return nil
	}
	err = m.renewRemote(ctx, driveID)
	if err != nil && left > 0 {
		m.log.Warn("no new storage key, mounting with the old one", "id", driveID, "left", left.String(), "err", err)
		return nil
	}
	return err
}

func (m *Manager) remote(driveID string) (*confSection, error) {
	m.confMu.Lock()
	defer m.confMu.Unlock()
	sections, err := m.readConf()
	if err != nil {
		return nil, err
	}
	i := findSection(sections, remoteName(driveID))
	if i < 0 {
		return nil, nil
	}
	return &sections[i], nil
}

func (m *Manager) keyLeft(driveID string) (left time.Duration, temporary bool, err error) {
	saved, err := m.remote(driveID)
	if err != nil || saved == nil {
		return 0, false, err
	}
	left, temporary = m.timeLeft(*saved)
	return left, temporary, nil
}

func (m *Manager) timeLeft(s confSection) (time.Duration, bool) {
	for _, line := range strings.Split(s.body, "\n") {
		raw, ok := strings.CutPrefix(strings.TrimSpace(line), expiresMark)
		if !ok {
			continue
		}
		at, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			return 0, true
		}
		return at.Sub(m.now()), true
	}
	return 0, false
}

func (m *Manager) keyRetryDue(driveID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	at, ok := m.keyAskedAt[driveID]
	return !ok || m.now().Sub(at) >= keyRetryEvery
}

func (m *Manager) renewRemote(ctx context.Context, driveID string) error {
	m.mu.Lock()
	m.keyAskedAt[driveID] = m.now()
	m.mu.Unlock()
	creds, err := m.creds.GetStorageCredentials(ctx, driveID)
	if err != nil {
		return fmt.Errorf("storage key: %w", err)
	}
	if err := m.putRemote(driveID, creds); err != nil {
		return fmt.Errorf("write rclone config: %w", err)
	}
	m.log.Info("storage key written", "id", driveID, "expires_at", creds.ExpiresAt)
	return nil
}

func (m *Manager) putRemote(driveID string, c *client.StorageCredentials) error {
	for _, v := range []string{c.AccessKey, c.SecretKey, c.Endpoint, c.SessionToken} {
		if strings.ContainsAny(v, "\r\n") {
			return fmt.Errorf("storage key of %s has a malformed value", driveID)
		}
	}
	name := remoteName(driveID)
	body := fmt.Sprintf(`[%s]
type = s3
provider = Other
env_auth = false
access_key_id = %s
secret_access_key = %s
endpoint = %s
force_path_style = false
acl = private
no_check_bucket = true
`, name, c.AccessKey, c.SecretKey, c.Endpoint)
	if c.SessionToken != "" {
		body += "session_token = " + c.SessionToken + "\n"
	}
	if c.ExpiresAt != nil {
		body += expiresMark + c.ExpiresAt.UTC().Format(time.RFC3339) + "\n"
	}
	return m.storeRemote(confSection{name: name, body: body})
}

func (m *Manager) storeRemote(section confSection) error {
	m.confMu.Lock()
	defer m.confMu.Unlock()
	sections, err := m.readConf()
	if err != nil {
		return err
	}
	if i := findSection(sections, section.name); i >= 0 {
		sections[i] = section
	} else {
		sections = append(sections, section)
	}
	return m.writeConf(sections)
}

func (m *Manager) dropRemote(driveID string) error {
	name := remoteName(driveID)
	m.confMu.Lock()
	defer m.confMu.Unlock()
	sections, err := m.readConf()
	if err != nil {
		return err
	}
	i := findSection(sections, name)
	if i < 0 {
		return nil
	}
	m.mu.Lock()
	delete(m.keyAskedAt, driveID)
	delete(m.renewErrs, driveID)
	m.mu.Unlock()
	return m.writeConf(append(sections[:i], sections[i+1:]...))
}

func (m *Manager) readConf() ([]confSection, error) {
	raw, err := os.ReadFile(m.rcloneConfigPath)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var sections []confSection
	current := confSection{}
	flush := func() {
		if current.name != "" || strings.TrimSpace(current.body) != "" {
			sections = append(sections, current)
		}
	}
	for _, line := range strings.SplitAfter(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
			flush()
			current = confSection{name: strings.TrimSpace(trimmed[1 : len(trimmed)-1])}
		}
		current.body += line
	}
	flush()
	return sections, nil
}

func (m *Manager) writeConf(sections []confSection) error {
	var b strings.Builder
	for i, s := range sections {
		if i > 0 {
			b.WriteString("\n")
		}
		b.WriteString(strings.TrimRight(s.body, "\n"))
		b.WriteString("\n")
	}
	if err := os.MkdirAll(filepath.Dir(m.rcloneConfigPath), 0o700); err != nil {
		return err
	}
	tmp := m.rcloneConfigPath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, configFileMode)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(b.String()); err != nil {
		f.Close()
		return err
	}
	if err := f.Chmod(configFileMode); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, m.rcloneConfigPath)
}

func findSection(sections []confSection, name string) int {
	for i, s := range sections {
		if s.name == name {
			return i
		}
	}
	return -1
}
