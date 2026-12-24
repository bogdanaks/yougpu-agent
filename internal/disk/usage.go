package disk

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type procMount struct {
	id    string
	dev   string
	point string
}

var mountPathEscapes = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

func diskInUse(procDir, mountPath string) (bool, error) {
	mounts, err := readMounts(filepath.Join(procDir, "self", "mountinfo"))
	if err != nil {
		return false, err
	}
	dev := ""
	for _, mt := range mounts {
		if mt.point == filepath.Clean(mountPath) {
			dev = mt.dev
		}
	}
	if dev == "" {
		return false, fmt.Errorf("%s is not among the mounts", mountPath)
	}
	entries, err := os.ReadDir(procDir)
	if err != nil {
		return false, err
	}
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		if processUses(filepath.Join(procDir, e.Name()), dev) {
			return true, nil
		}
	}
	return false, nil
}

func processUses(proc, dev string) bool {
	mounts, err := readMounts(filepath.Join(proc, "mountinfo"))
	if err != nil {
		return false
	}
	ids := map[string]bool{}
	cwd, _ := os.Readlink(filepath.Join(proc, "cwd"))
	for _, mt := range mounts {
		if mt.dev != dev {
			continue
		}
		ids[mt.id] = true
		if cwd == mt.point || strings.HasPrefix(cwd, mt.point+"/") {
			return true
		}
	}
	return len(ids) > 0 && (hasOpenFile(proc, ids) || hasMappedFile(proc, dev))
}

func hasOpenFile(proc string, mountIDs map[string]bool) bool {
	fds, _ := filepath.Glob(filepath.Join(proc, "fdinfo", "*"))
	for _, fd := range fds {
		raw, err := os.ReadFile(fd)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(raw), "\n") {
			if id, ok := strings.CutPrefix(line, "mnt_id:"); ok && mountIDs[strings.TrimSpace(id)] {
				return true
			}
		}
	}
	return false
}

func hasMappedFile(proc, dev string) bool {
	f, err := os.Open(filepath.Join(proc, "maps"))
	if err != nil {
		return false
	}
	defer f.Close()
	lines := bufio.NewScanner(f)
	for lines.Scan() {
		if fields := strings.Fields(lines.Text()); len(fields) > 4 && decimalDev(fields[3]) == dev {
			return true
		}
	}
	return false
}

func decimalDev(hexDev string) string {
	major, minor, _ := strings.Cut(hexDev, ":")
	a, errA := strconv.ParseUint(major, 16, 32)
	b, errB := strconv.ParseUint(minor, 16, 32)
	if errA != nil || errB != nil {
		return ""
	}
	return fmt.Sprintf("%d:%d", a, b)
}

func readMounts(path string) ([]procMount, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var mounts []procMount
	for _, line := range strings.Split(string(raw), "\n") {
		if f := strings.Fields(line); len(f) > 4 {
			mounts = append(mounts, procMount{id: f[0], dev: f[2], point: mountPathEscapes.Replace(f[4])})
		}
	}
	return mounts, nil
}
