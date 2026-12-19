package eventstream

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The copy of pgtest takes the node mirror the runner routes a CI lease to,
// and sends it no credential (qits-3324).
func TestPgtestTakesTheNodeMirrorWithoutACredential(t *testing.T) {
	a := artifact{os: "linux", arch: "amd64", version: Version}
	t.Setenv("QITS_DOMAIN", "example.test")
	netrc := filepath.Join(t.TempDir(), "netrc")
	os.WriteFile(netrc, []byte("machine 10.0.3.1 login oauth2 password secret\nmachine registry.qits.example.test login oauth2 password secret\n"), 0o600)
	t.Setenv("NETRC", netrc)
	t.Setenv("GOAUTH", "netrc")

	node := "http://10.0.3.1:47380/artifacts/registry/artifacts/maven/central"
	t.Setenv("QITS_MAVEN_CENTRAL_URL", node)
	if base, header, err := source(a); err != nil || base.String() != node || len(header) != 0 {
		t.Fatalf("node mirror: %v %v %v", base, header, err)
	}
	if legacy, header, err := func() (*url.URL, http.Header, error) {
		t.Setenv("QITS_MAVEN_CENTRAL_URL", "http://10.0.3.1:47380/artifacts/mirror/mirror/maven/central")
		return source(a)
	}(); err != nil || legacy.String() != "http://10.0.3.1:47380/artifacts/mirror/mirror/maven/central" || len(header) != 0 {
		t.Fatalf("legacy node mirror: %v %v %v", legacy, header, err)
	}
	t.Setenv("QITS_MAVEN_CENTRAL_URL", "")
	if _, header, err := source(a); err != nil || header.Get("Authorization") == "" {
		t.Fatalf("platform mirror: %v %v", header, err)
	}
	for _, raw := range []string{
		"http://gateway:47380/artifacts/registry/x", "http://10.0.3.1/artifacts/registry/x",
		"http://10.0.3.1:47380/artifacts/other/x", "http://10.0.3.1:47380/artifacts/registry/x?q",
		"https://repo1.maven.org/maven2",
	} {
		t.Setenv("QITS_MAVEN_CENTRAL_URL", raw)
		if _, _, err := source(a); err == nil || !strings.Contains(err.Error(), "node mirror address") {
			t.Errorf("%s: %v", raw, err)
		}
	}
}

// A public address is no node mirror, and a jar that is not the pinned one
// is refused before anything is cached (qits-3324).
func TestPgtestRefusesAPublicNodeAndATamperedJar(t *testing.T) {
	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_MAVEN_CENTRAL_URL", "http://8.8.8.8:47380/artifacts/mirror/mirror/maven/central")
	if _, _, err := mavenCentral(); err == nil {
		t.Fatal("a public node mirror address was accepted")
	}
	a := artifact{os: "linux", arch: "amd64", version: Version}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("PK not the jar"))
	}))
	defer srv.Close()
	base, _ := url.Parse(srv.URL + "/artifacts/mirror/mirror/maven/central")
	cache := t.TempDir()
	if err := a.fetch(srv.Client(), base, nil, cache); err == nil || !strings.Contains(err.Error(), "is not the pinned") {
		t.Fatalf("err %v", err)
	}
	if entries, _ := os.ReadDir(cache); len(entries) != 0 {
		t.Fatalf("the cache holds %v", entries)
	}
}
