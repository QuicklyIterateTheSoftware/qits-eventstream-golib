package eventstream

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestModuleLineIsTheOnlyPlaceTheDomainIsWritten holds the owner ruling of
// epic qits-3101: the module path is qits.<QITS_DOMAIN>/<repository>, and the
// domain is never written anywhere else, so a domain change rewrites one line
// here (see README.md, "Module path").
func TestModuleLineIsTheOnlyPlaceTheDomainIsWritten(t *testing.T) {
	raw, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^module qits\.([a-z0-9.-]+)/qits-eventstream-golib$`).FindSubmatch(raw)
	if m == nil {
		t.Fatal("go.mod's module line is not qits.<domain>/qits-eventstream-golib")
	}
	domain := string(m[1])

	err = filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == ".qits-reports" || d.Name() == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if path == "go.mod" || path == "go.sum" {
			return nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if strings.Contains(string(content), domain) {
			t.Errorf("%s writes the domain %q; derive it from QITS_DOMAIN or the module line instead", path, domain)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
