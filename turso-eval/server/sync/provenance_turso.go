//go:build turso

package sync

// Provenance of the Turso library and Go driver in use, read from inside the
// process after the library is loaded: the mapped libturso file and its
// SHA-256 (from /proc/self/maps), the patched driver's NativeBridgeMode(), and
// which of the patch's optional native symbols resolve in that library.

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/ebitengine/purego"
	turso "turso.tech/database/tursogo"
)

var optionalSymbols = []string{
	"turso_connection_interrupt", "turso_connection_set_query_timeout_ms",
	"turso_statement_bind_all_v1", "turso_statement_bind_execute_v1", "turso_statement_bind_step_row_v1",
	"turso_statement_step_row_v1", "turso_statement_read_row_v1", "turso_statement_metadata_v1", "turso_bytes_deinit_v1",
}

func provenance() string {
	maps, _ := os.ReadFile("/proc/self/maps")
	lib := ""
	for _, l := range strings.Split(string(maps), "\n") {
		if i := strings.Index(l, "/"); i >= 0 && strings.Contains(l, "libturso") {
			lib = strings.TrimSpace(l[i:])
			break
		}
	}
	if lib == "" {
		return "turso library: NOT LOADED; driver bridge=" + turso.NativeBridgeMode()
	}
	sum := "?"
	if f, err := os.Open(lib); err == nil {
		h := sha256.New()
		io.Copy(h, f)
		f.Close()
		sum = hex.EncodeToString(h.Sum(nil))[:16]
	}
	found, missing := 0, []string{}
	if h, err := purego.Dlopen(lib, purego.RTLD_NOW|purego.RTLD_GLOBAL); err == nil {
		for _, s := range optionalSymbols {
			if _, err := purego.Dlsym(h, s); err == nil {
				found++
			} else {
				missing = append(missing, s)
			}
		}
	}
	return fmt.Sprintf("turso library=%s sha256[:16]=%s driver(patched) bridge=%s optional-symbols=%d/%d missing=%v",
		lib, sum, turso.NativeBridgeMode(), found, len(optionalSymbols), missing)
}
