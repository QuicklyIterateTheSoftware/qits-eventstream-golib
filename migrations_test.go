package eventstream

import (
	"bufio"
	"bytes"
	"hash/crc32"
	"io/fs"
	"testing"
)

// The Flyway history the Java library's V1..V6 leave behind, as Flyway
// 11.7.2 recorded it. A service that ran them can switch to this library
// without running them again only while these stay equal.
var flywayHistory = map[string]struct {
	version, description string
	checksum             int32
}{
	"V1__init.sql":              {"1", "init", -1830977506},
	"V2__outbox_refusals.sql":   {"2", "outbox refusals", -2023819063},
	"V3__durable_consumers.sql": {"3", "durable consumers", -776559504},
	"V4__environment.sql":       {"4", "environment", 363960417},
	"V5__publisher.sql":         {"5", "publisher", 2098223855},
	"V6__chain_context.sql":     {"6", "chain context", 1699934211},
}

func TestMigrationsMatchTheJavaLibrarysFlywayHistory(t *testing.T) {
	entries, err := fs.ReadDir(Migrations, ".")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(flywayHistory) {
		t.Errorf("%d migrations, want %d", len(entries), len(flywayHistory))
	}
	for _, e := range entries {
		want, ok := flywayHistory[e.Name()]
		if !ok {
			t.Errorf("%s is not one of the Java library's migrations; add it there too, and here", e.Name())
			continue
		}
		raw, _ := fs.ReadFile(Migrations, e.Name())
		if got := flywayChecksum(raw); got != want.checksum {
			t.Errorf("%s: checksum %d, Flyway recorded %d: an applied migration was edited", e.Name(), got, want.checksum)
		}
	}
}

// flywayChecksum is Flyway's CRC32 over the script's lines without their
// line breaks (Java's BufferedReader.readLine), after a byte order mark.
func flywayChecksum(script []byte) int32 {
	script = bytes.TrimPrefix(script, []byte{0xEF, 0xBB, 0xBF})
	crc := crc32.NewIEEE()
	sc := bufio.NewScanner(bytes.NewReader(script))
	sc.Buffer(make([]byte, 0, 64*1024), len(script)+1)
	sc.Split(func(data []byte, atEOF bool) (int, []byte, error) {
		if atEOF && len(data) == 0 {
			return 0, nil, nil
		}
		if i := bytes.IndexAny(data, "\r\n"); i >= 0 {
			if data[i] == '\r' {
				if i+1 < len(data) {
					if data[i+1] == '\n' {
						return i + 2, data[:i], nil
					}
					return i + 1, data[:i], nil
				}
				if !atEOF {
					return 0, nil, nil
				}
			}
			return i + 1, data[:i], nil
		}
		if atEOF {
			return len(data), data, nil
		}
		return 0, nil, nil
	})
	for sc.Scan() {
		crc.Write(sc.Bytes())
	}
	return int32(crc.Sum32())
}
