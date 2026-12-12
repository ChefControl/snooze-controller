package access

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// API keys for the gateway. Every request Traefik sends to /auth must carry one, as
// "Authorization: Bearer <key>" (OpenAI clients) or "x-api-key: <key>" (Anthropic clients).
// Keys are files in a directory, normally a mounted Secret: the file name is the key's name
// (one per client, so one can be revoked alone) and the content is the key. The directory is
// re-read every keyReload, so adding or removing a key in the Secret needs no restart.
// Keys are never logged; only their names are.

const keyReload = 10 * time.Second

type namedKey struct {
	name string
	sum  [sha256.Size]byte
}

type KeyStore struct {
	dir string

	mu     sync.Mutex
	keys   []namedKey
	loaded time.Time
	err    error
}

func NewKeyStore(dir string) *KeyStore {
	k := &KeyStore{dir: dir}
	k.reload(time.Now())
	return k
}

// reload reads the directory. A Secret volume holds the keys as symlinks next to hidden
// "..data" entries; hidden names and directories are skipped. On a read error the last good
// set is kept.
func (k *KeyStore) reload(now time.Time) {
	k.loaded = now
	ents, err := os.ReadDir(k.dir)
	if err != nil {
		k.err = err
		return
	}
	var keys []namedKey
	for _, e := range ents {
		name := e.Name()
		if strings.HasPrefix(name, ".") {
			continue
		}
		p := filepath.Join(k.dir, name)
		if fi, err := os.Stat(p); err != nil || fi.IsDir() {
			continue
		}
		b, err := os.ReadFile(p)
		if err != nil {
			k.err = err
			return
		}
		v := strings.TrimSpace(string(b))
		if v == "" {
			continue
		}
		keys = append(keys, namedKey{name: name, sum: sha256.Sum256([]byte(v))})
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].name < keys[j].name })
	k.keys, k.err = keys, nil
}

// Err is the error from the last read of the directory, or nil.
func (k *KeyStore) Err() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.err
}

// Names lists the loaded keys' names.
func (k *KeyStore) Names() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := make([]string, len(k.keys))
	for i, nk := range k.keys {
		out[i] = nk.name
	}
	return out
}

// Match reports which key, if any, equals presented. It hashes presented and compares it with
// every key in constant time, without stopping at a match, so timing tells nothing about the keys.
func (k *KeyStore) Match(presented string) (string, bool) {
	k.mu.Lock()
	if now := time.Now(); now.Sub(k.loaded) >= keyReload {
		k.reload(now)
	}
	keys := k.keys
	k.mu.Unlock()
	if presented == "" {
		return "", false
	}
	sum := sha256.Sum256([]byte(presented))
	found := -1
	for i := range keys {
		if subtle.ConstantTimeCompare(sum[:], keys[i].sum[:]) == 1 {
			found = i
		}
	}
	if found < 0 {
		return "", false
	}
	return keys[found].name, true
}

// PresentedKey returns the key a request carries, from Authorization: Bearer or x-api-key.
func PresentedKey(r *http.Request) string {
	if a := r.Header.Get("Authorization"); len(a) > 7 && strings.EqualFold(a[:7], "bearer ") {
		return strings.TrimSpace(a[7:])
	}
	return strings.TrimSpace(r.Header.Get("X-Api-Key"))
}
