package cache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type State string

const (
	StateMissing State = "missing"
	StateReady   State = "ready"
	StateDirty   State = "dirty"
	StateLoading State = "loading"
)

type EventOp string

const (
	EventCreate EventOp = "create"
	EventUpdate EventOp = "update"
	EventDelete EventOp = "delete"
)

type Event struct {
	Path    string
	Op      EventOp
	Version string
	Mtime   time.Time
}

type Entry struct {
	Path       string
	CachePath  string
	Size       int64
	Version    string
	Mtime      time.Time
	LastAccess time.Time
	HitCount   int64
	State      State
}

type Config struct {
	NFSRoot          string
	CacheRoot        string
	MaxCacheBytes    int64
	HighWatermark    float64
	LowWatermark     float64
	MaxFileSizeBytes int64
	RefreshWorkers   int
}

type Manager struct {
	cfg Config

	mu       sync.RWMutex
	entries  map[string]*Entry
	inFlight map[string]*sync.WaitGroup

	refreshQ chan string
}

func NewManager(cfg Config) (*Manager, error) {
	if cfg.NFSRoot == "" || cfg.CacheRoot == "" {
		return nil, errors.New("NFSRoot and CacheRoot are required")
	}
	if cfg.HighWatermark <= 0 || cfg.LowWatermark <= 0 || cfg.HighWatermark <= cfg.LowWatermark {
		return nil, errors.New("invalid watermarks")
	}
	if cfg.RefreshWorkers <= 0 {
		cfg.RefreshWorkers = 2
	}
	if err := os.MkdirAll(cfg.CacheRoot, 0o755); err != nil {
		return nil, err
	}
	m := &Manager{cfg: cfg, entries: make(map[string]*Entry), inFlight: make(map[string]*sync.WaitGroup), refreshQ: make(chan string, 4096)}
	for i := 0; i < cfg.RefreshWorkers; i++ {
		go m.refreshLoop()
	}
	return m, nil
}

func (m *Manager) OnEvent(ev Event) {
	path := cleanRelPath(ev.Path)
	if path == "" {
		return
	}
	if ev.Op == EventDelete {
		m.deleteEntry(path)
		return
	}

	m.mu.Lock()
	e, ok := m.entries[path]
	if !ok {
		e = &Entry{Path: path, CachePath: m.cachePath(path), State: StateDirty}
		m.entries[path] = e
	}
	e.State = StateDirty
	if ev.Version != "" {
		e.Version = ev.Version
	}
	if !ev.Mtime.IsZero() {
		e.Mtime = ev.Mtime
	}
	m.mu.Unlock()

	select {
	case m.refreshQ <- path:
	default:
	}
}

func (m *Manager) Read(ctx context.Context, relPath string) (io.ReadCloser, string, error) {
	path := cleanRelPath(relPath)
	if path == "" {
		return nil, "", errors.New("invalid path")
	}

	m.mu.RLock()
	e, ok := m.entries[path]
	if ok && e.State == StateReady {
		e.LastAccess = time.Now()
		e.HitCount++
		cachePath := e.CachePath
		m.mu.RUnlock()
		f, err := os.Open(cachePath)
		if err == nil {
			return f, "tmpfs", nil
		}
	} else {
		m.mu.RUnlock()
	}

	nfsPath := filepath.Join(m.cfg.NFSRoot, path)
	f, err := os.Open(nfsPath)
	if err != nil {
		return nil, "", err
	}
	if !ok {
		m.markMissing(path)
	}
	return f, "nfs", nil
}

func (m *Manager) EvictIfNeeded() error {
	used, err := m.currentUsageLocked()
	if err != nil {
		return err
	}
	high := int64(float64(m.cfg.MaxCacheBytes) * m.cfg.HighWatermark)
	low := int64(float64(m.cfg.MaxCacheBytes) * m.cfg.LowWatermark)
	if used <= high {
		return nil
	}

	m.mu.Lock()
	candidates := make([]*Entry, 0, len(m.entries))
	for _, e := range m.entries {
		if e.State == StateReady {
			candidates = append(candidates, e)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].LastAccess.Equal(candidates[j].LastAccess) {
			return candidates[i].Size > candidates[j].Size
		}
		return candidates[i].LastAccess.Before(candidates[j].LastAccess)
	})

	for _, e := range candidates {
		if used <= low {
			break
		}
		_ = os.Remove(e.CachePath)
		used -= e.Size
		e.State = StateMissing
		e.Size = 0
	}
	m.mu.Unlock()
	return nil
}

func (m *Manager) refreshLoop() {
	for path := range m.refreshQ {
		m.refresh(path)
	}
}

func (m *Manager) refresh(path string) {
	wg, shouldLoad := m.beginLoad(path)
	if !shouldLoad {
		return
	}
	defer m.endLoad(path, wg)

	nfsPath := filepath.Join(m.cfg.NFSRoot, path)
	st, err := os.Stat(nfsPath)
	if err != nil {
		m.markMissing(path)
		return
	}
	if m.cfg.MaxFileSizeBytes > 0 && st.Size() > m.cfg.MaxFileSizeBytes {
		m.markMissing(path)
		return
	}

	cachePath := m.cachePath(path)
	if err := os.MkdirAll(filepath.Dir(cachePath), 0o755); err != nil {
		return
	}
	tmp := fmt.Sprintf("%s.tmp.%d", cachePath, time.Now().UnixNano())
	if err := copyFile(nfsPath, tmp); err != nil {
		_ = os.Remove(tmp)
		return
	}
	if err := os.Rename(tmp, cachePath); err != nil {
		_ = os.Remove(tmp)
		return
	}

	m.mu.Lock()
	e, ok := m.entries[path]
	if !ok {
		e = &Entry{Path: path, CachePath: cachePath}
		m.entries[path] = e
	}
	e.State = StateReady
	e.Size = st.Size()
	e.LastAccess = time.Now()
	m.mu.Unlock()

	_ = m.EvictIfNeeded()
}

func (m *Manager) beginLoad(path string) (*sync.WaitGroup, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if wg, ok := m.inFlight[path]; ok {
		return wg, false
	}
	wg := &sync.WaitGroup{}
	wg.Add(1)
	m.inFlight[path] = wg
	e, ok := m.entries[path]
	if !ok {
		e = &Entry{Path: path, CachePath: m.cachePath(path)}
		m.entries[path] = e
	}
	e.State = StateLoading
	return wg, true
}

func (m *Manager) endLoad(path string, wg *sync.WaitGroup) {
	wg.Done()
	m.mu.Lock()
	delete(m.inFlight, path)
	m.mu.Unlock()
}

func (m *Manager) markMissing(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[path]
	if !ok {
		e = &Entry{Path: path, CachePath: m.cachePath(path)}
		m.entries[path] = e
	}
	e.State = StateMissing
}

func (m *Manager) deleteEntry(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[path]
	if ok {
		_ = os.Remove(e.CachePath)
	}
	delete(m.entries, path)
}

func (m *Manager) cachePath(relPath string) string {
	return filepath.Join(m.cfg.CacheRoot, relPath)
}

func (m *Manager) currentUsageLocked() (int64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var total int64
	for _, e := range m.entries {
		if e.State == StateReady {
			total += e.Size
		}
	}
	return total, nil
}

func cleanRelPath(p string) string {
	p = filepath.Clean(strings.TrimSpace(p))
	p = strings.TrimPrefix(p, "/")
	if p == "." || strings.HasPrefix(p, "../") {
		return ""
	}
	return p
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()
	if _, err = io.Copy(out, in); err != nil {
		return err
	}
	return out.Sync()
}
