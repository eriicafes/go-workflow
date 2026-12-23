package localworld

import (
	"crypto/rand"
	"encoding/hex"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/internal/flowroute"
)

const (
	// queueKeyFile is the file in the data directory that holds the app's
	// queue key, the Workflow SDK's QUEUE_AUTH_KEY_FILE.
	queueKeyFile = "queue-auth-key"
	// queueKeyReloadInterval is how often a refused key reloads the file at
	// most.
	queueKeyReloadInterval = 250 * time.Millisecond
)

// queueKeys holds the queue key of each data directory this process uses, by
// absolute path, so Worlds on one directory share it.
var queueKeys sync.Map

// queueKey is the app's queue key of one data directory, as the Workflow
// SDK's Local World keeps it: the process that serves the flow route writes a
// new key to the directory's key file when it starts, and senders read it
// from there.
type queueKey struct {
	dir string

	mu sync.Mutex
	// key is the key this process holds: generated, or last read from the
	// file.
	key string
	// writer is whether this process wrote the file's key, so it writes it
	// again when the file is gone.
	writer     bool
	lastReload time.Time
	loggedFail bool
}

// queueKeyOf returns the queue key of the data directory dir.
func queueKeyOf(dir string) *queueKey {
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	key, _ := queueKeys.LoadOrStore(dir, &queueKey{dir: dir})
	return key.(*queueKey)
}

// regenerate writes a new key to the file, once per process.
func (k *queueKey) regenerate() {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.writer {
		return
	}
	k.writer, k.key = true, flowroute.NewKey()
	k.write()
}

// current returns the key to send: the one in memory, or the file's.
func (k *queueKey) current() string {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.key == "" {
		k.reload()
	}
	return k.key
}

// refresh reads the file again after the flow route refused the key, since
// the app may have written a new one, and returns the key.
func (k *queueKey) refresh() string {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.reload()
	return k.key
}

// verify reports whether presented is the key. On a mismatch it reads the
// file again, at most every queueKeyReloadInterval, since another process of
// the app may have written a new key.
func (k *queueKey) verify(presented string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if flowroute.SameKey(presented, k.key) {
		return true
	}
	if time.Since(k.lastReload) < queueKeyReloadInterval {
		return false
	}
	k.lastReload = time.Now()
	k.reload()
	return flowroute.SameKey(presented, k.key)
}

// reload reads the key from the file, or writes this process's key again
// when it wrote the file and the file is gone. Callers hold mu.
func (k *queueKey) reload() {
	data, err := os.ReadFile(filepath.Join(k.dir, queueKeyFile))
	if value := strings.TrimSpace(string(data)); err == nil && flowroute.WellFormedKey(value) {
		k.key = value
		return
	}
	if k.writer && k.key != "" {
		k.write()
	}
}

// write writes the key to the file, owner-only, through a temporary file
// renamed over it so a reader never sees part of a key. Callers hold mu.
func (k *queueKey) write() {
	if err := writeQueueKey(k.dir, k.key); err != nil && !k.loggedFail {
		k.loggedFail = true
		log.Printf("workflow/local: write the queue key to %s: %v; other processes of the app cannot deliver to its flow route until it is written", filepath.Join(k.dir, queueKeyFile), err)
	}
}

func writeQueueKey(dir, key string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	suffix := make([]byte, 6)
	_, _ = rand.Read(suffix)
	tmp := filepath.Join(dir, "."+queueKeyFile+"."+hex.EncodeToString(suffix)+".tmp")
	if err := os.WriteFile(tmp, []byte(key+"\n"), 0o600); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, queueKeyFile)); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}
