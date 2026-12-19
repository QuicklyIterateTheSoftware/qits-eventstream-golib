// A test-only copy of qits-integrations-golib's pgtest/pgtest.go, as of
// qits-4070 (Postgres listens on the DSN's 127.0.0.1 alone, and pgtest checks
// the DSN reaches its own server): an embedded Postgres per test package, so
// no test skips for a missing database. A copy, not an import, because the
// domain is written only in go.mod's module line (AGENTS.md). Keep it equal to
// pgtest.

package eventstream

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5"
)

// Version is the Postgres the Java services' embedded Postgres uses
// (zonky.postgres-binaries.version in their poms). Change both together.
const Version = "18.6.0"

// noDownload is the library's repository URL: a scheme its http.Get refuses,
// so a missing cache fails instead of fetching.
const noDownload = "file:///pgtest-never-downloads"

var (
	mu       sync.Mutex
	inRun    bool
	current  *server
	startErr error
)

type server struct {
	pg  *embeddedpostgres.EmbeddedPostgres
	dsn string
	dir string
}

// Run runs the package's tests and then stops its Postgres, if one was
// started. Call it from TestMain: os.Exit(pgtest.Run(m)).
func Run(m *testing.M) int { return run(m) }

// run is Run for anything that runs tests, so a test can run it.
func run(m interface{ Run() int }) int {
	mu.Lock()
	inRun = true
	mu.Unlock()
	code := m.Run()
	mu.Lock()
	defer mu.Unlock()
	if current != nil {
		if err := current.stop(); err != nil {
			fmt.Fprintln(os.Stderr, "pgtest:", err)
			if code == 0 {
				code = 1
			}
		}
		current = nil
	}
	return code
}

// DSN returns the connection string of the package's Postgres (user,
// password and database postgres), starting it on first use. It fails t when
// Postgres cannot start, and when Run is not in TestMain, because the server
// would then outlive the tests.
func DSN(t testing.TB) string {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	if !inRun {
		t.Fatal("pgtest: call os.Exit(pgtest.Run(m)) from TestMain, so the server stops with the tests")
	}
	if current == nil && startErr == nil {
		var logs io.Writer = io.Discard
		if testing.Verbose() {
			logs = os.Stderr
		}
		current, startErr = start(logs)
	}
	if startErr != nil {
		t.Fatalf("pgtest: no Postgres for this test: %v", startErr)
	}
	return current.dsn
}

func start(logs io.Writer) (*server, error) {
	cache, err := cacheDir()
	if err != nil {
		return nil, err
	}
	a, err := thisPlatform()
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(a.cacheFile(cache)); err != nil {
		base, header, err := source(a)
		if err != nil {
			return nil, err
		}
		if err := a.fetch(httpClient, base, header, cache); err != nil {
			return nil, err
		}
	}
	var last error
	for attempt := 0; attempt < attempts; attempt++ {
		port, err := pickPort()
		if err != nil {
			return nil, err
		}
		dir, err := os.MkdirTemp("", "pgtest-")
		if err != nil {
			return nil, err
		}
		pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
			Version(embeddedpostgres.PostgresVersion(Version)).
			Port(uint32(port)).
			CachePath(cache).
			RuntimePath(filepath.Join(dir, "runtime")).
			DataPath(filepath.Join(dir, "data")).
			BinariesPath(filepath.Join(dir, "binaries")).
			BinaryRepositoryURL(noDownload).
			StartParameters(map[string]string{
				// The data is thrown away with the tests, so nothing waits
				// for the disk: a package that makes hundreds of schemas
				// runs in about half the time.
				"fsync": "off", "synchronous_commit": "off", "full_page_writes": "off",
				// Only the address of the DSN, and no unix socket. Another
				// process can take the port between freePort and the start;
				// with the default addresses Postgres then starts on ::1
				// alone and the tests are refused on 127.0.0.1 (qits-4070).
				// With one address, a taken port fails the start, and the
				// next attempt takes a new port.
				"listen_addresses": "127.0.0.1", "unix_socket_directories": "",
			}).
			StartTimeout(60 * time.Second).
			Logger(logs))
		if last = pg.Start(); last != nil {
			_ = os.RemoveAll(dir)
			continue
		}
		s := &server{
			pg:  pg,
			dsn: fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/postgres?sslmode=disable", port),
			dir: dir,
		}
		if last = s.reachable(); last == nil {
			return s, nil
		}
		if err := s.stop(); err != nil {
			last = fmt.Errorf("%w; %v", last, err)
		}
	}
	return nil, last
}

// attempts is how many ports start tries.
const attempts = 3

// pickPort is freePort; a test replaces it to hand out a taken port.
var pickPort = freePort

// reachable connects with the DSN, as the tests will, and checks that the
// server there is this one: its data directory is s.dir's.
func (s *server) reachable() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, s.dsn)
	if err != nil {
		return fmt.Errorf("the started Postgres does not answer its DSN: %w", err)
	}
	defer conn.Close(ctx)
	var dataDir string
	if err := conn.QueryRow(ctx, "SHOW data_directory").Scan(&dataDir); err != nil {
		return fmt.Errorf("the started Postgres does not answer its DSN: %w", err)
	}
	want, err := filepath.EvalSymlinks(filepath.Join(s.dir, "data"))
	if err != nil {
		return err
	}
	if got, err := filepath.EvalSymlinks(dataDir); err != nil || got != want {
		return fmt.Errorf("the DSN reaches another Postgres, with data directory %s", dataDir)
	}
	return nil
}

// stop stops the server at once and removes its directory. The library's own
// Stop is a fast shutdown, which writes a checkpoint first and gives up after
// pg_ctl's 60 seconds: after a package that made and dropped hundreds of
// schemas, on a busy CI slot, that failed packages whose tests had all passed
// (qits-3424). The data is thrown away, so the checkpoint buys nothing.
func (s *server) stop() error {
	out, err := exec.Command(filepath.Join(s.dir, "binaries", "bin", "pg_ctl"), "stop", "-w", "-m", "immediate",
		"-D", filepath.Join(s.dir, "data")).CombinedOutput()
	if err != nil {
		err = fmt.Errorf("stopping Postgres: %w: %s", err, bytes.TrimSpace(out))
	}
	if rmErr := os.RemoveAll(s.dir); err == nil {
		err = rmErr
	}
	return err
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// cacheDir is where the verified archive is kept between runs.
func cacheDir() (string, error) {
	dir, err := os.UserCacheDir()
	if err != nil {
		return "", fmt.Errorf("no cache directory: %w", err)
	}
	return filepath.Join(dir, "qits-pgtest"), nil
}

// artifact is one zonky binaries jar: io.zonky.test.postgres:
// embedded-postgres-binaries-<os>-<arch>:<version>.
type artifact struct{ os, arch, version string }

// thisPlatform names the jar for this machine, as the library would.
func thisPlatform() (artifact, error) {
	_, err := os.Stat("/etc/alpine-release")
	return platform(runtime.GOOS, runtime.GOARCH, err == nil)
}

// platform names the jar for an os, an arch and a libc (alpine's musl or not).
func platform(goos, goarch string, alpine bool) (artifact, error) {
	a := artifact{os: goos, arch: goarch, version: Version}
	switch {
	case a.os == "linux" && a.arch == "amd64":
	case a.os == "linux" && a.arch == "arm64", a.os == "darwin" && a.arch == "arm64":
		a.arch = "arm64v8"
	case a.os == "darwin" && a.arch == "amd64":
	default:
		return a, fmt.Errorf("no zonky Postgres binaries for %s/%s", a.os, a.arch)
	}
	if alpine && a.os == "linux" {
		a.arch += "-alpine"
	}
	return a, nil
}

func (a artifact) name() string {
	return "embedded-postgres-binaries-" + a.os + "-" + a.arch
}

// path is the jar's path in a Maven repository.
func (a artifact) path() string {
	return "io/zonky/test/postgres/" + a.name() + "/" + a.version + "/" + a.name() + "-" + a.version + ".jar"
}

// cacheFile is the file the library looks for in its cache.
func (a artifact) cacheFile(cache string) string {
	return filepath.Join(cache, a.name()+"-"+a.version+".txz")
}

var httpClient = &http.Client{
	Timeout: 5 * time.Minute,
	// Never carry the credential anywhere but the URL built here.
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// pinnedSHA256 is the SHA-256 of every jar pgtest can ask for, by file
// name (qits-3324). The jar's binaries run in the tests, and a node mirror
// is plain http, so the sum must not come from the channel the jar came
// through. Each was read from the platform's https mirror and matches Maven
// Central's .sha1 for the same jar. A new Version needs new sums here.
var pinnedSHA256 = map[string]string{
	"embedded-postgres-binaries-linux-amd64-18.6.0.jar":          "008ee189eaa7ca2b58bd01dd950291e638b998392cf982297acd4779ec898ac1",
	"embedded-postgres-binaries-linux-amd64-alpine-18.6.0.jar":   "1568b3805c3a3b99b5f4f0d7f6cf16e2a39075462ed47a614bfbabd92508350d",
	"embedded-postgres-binaries-linux-arm64v8-18.6.0.jar":        "5f54e016723afa6213925a8acb939bac52944b1d348f65c7a20f0cd2928c31be",
	"embedded-postgres-binaries-linux-arm64v8-alpine-18.6.0.jar": "dccf3c9c8438973e6e8cd9cd511af4a2c6a88d1c90a4cc0465a8f8797808e717",
	"embedded-postgres-binaries-darwin-amd64-18.6.0.jar":         "690941008aac9ee360820fde9bb7870a4f3dcac5e9e2f9e45e42333a436ad0f9",
	"embedded-postgres-binaries-darwin-arm64v8-18.6.0.jar":       "8f6ed6f38195b50a40712ada8b2a12060b6193c1a6977a6eb5cff053bb5a1b89",
}

// fetch downloads the jar from base, checks it against its pinned sum, and
// caches the .txz inside it where the library looks. Nothing is cached
// unless the sum matches.
func (a artifact) fetch(client *http.Client, base *url.URL, header http.Header, cache string) error {
	file := a.name() + "-" + a.version + ".jar"
	want, ok := pinnedSHA256[file]
	if !ok {
		return fmt.Errorf("%s: no pinned sha256 in pgtest; pin it before using this version or platform", file)
	}
	jar, err := get(client, base.String()+"/"+a.path(), header)
	if err != nil {
		return err
	}
	if got := sha256.Sum256(jar); hex.EncodeToString(got[:]) != want {
		return fmt.Errorf("%s: sha256 %s is not the pinned %s; the jar is refused", file, hex.EncodeToString(got[:]), want)
	}
	zr, err := zip.NewReader(bytes.NewReader(jar), int64(len(jar)))
	if err != nil {
		return fmt.Errorf("%s: %w", a.path(), err)
	}
	for _, f := range zr.File {
		if f.FileInfo().IsDir() || !strings.HasSuffix(f.Name, ".txz") {
			continue
		}
		if err := os.MkdirAll(cache, 0o755); err != nil {
			return err
		}
		tmp, err := os.CreateTemp(cache, ".download-*")
		if err != nil {
			return err
		}
		defer os.Remove(tmp.Name())
		r, err := f.Open()
		if err != nil {
			tmp.Close()
			return err
		}
		_, err = io.Copy(tmp, r)
		r.Close()
		if cerr := tmp.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
		return os.Rename(tmp.Name(), a.cacheFile(cache))
	}
	return fmt.Errorf("%s holds no .txz", a.path())
}

func get(client *http.Client, raw string, header http.Header) ([]byte, error) {
	req, err := http.NewRequest(http.MethodGet, raw, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range header {
		req.Header[k] = v
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET %s: %w", raw, err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s answered %s", raw, res.Status)
	}
	return io.ReadAll(res.Body)
}

// source is where the binaries of a come from and the header to send there:
// the platform's credential for the platform's mirror, nothing for a node
// mirror (it reads the platform with its own credential).
func source(a artifact) (*url.URL, http.Header, error) {
	base, platform, err := mavenCentral()
	if err != nil {
		return nil, nil, err
	}
	if !platform {
		return base, http.Header{}, nil
	}
	header, err := credential(base.String() + "/" + a.path())
	if err != nil {
		return nil, nil, err
	}
	return base, header, nil
}

// mavenCentral is where the binaries come from: QITS_MAVEN_CENTRAL_URL (the
// Java steps' variable), else qits-mirror's Maven Central under QITS_DOMAIN.
// Two forms are accepted, and platform says which one it is:
//
//   - https under qits.$QITS_DOMAIN: the platform. Only it gets the
//     credential.
//   - https://<host>/..., e.g. https://registry.qits.<QITS_DOMAIN>/artifacts/maven/central:
//     the platform cache. It receives the session's or netrc's Authorization header.
//   - http://<IPv4>:<port>/artifacts/registry/<path> or
//     http://<IPv4>:<port>/artifacts/mirror/<path>, the IPv4 private,
//     loopback or link-local: the node mirror the
//     runner routes a CI lease to (qits-3004, qits-3324). It gets no
//     credential.
//
// Neither may carry user information, a query or a fragment.
func mavenCentral() (u *url.URL, platform bool, err error) {
	domain := strings.TrimSpace(os.Getenv("QITS_DOMAIN"))
	if domain == "" {
		return nil, false, errors.New("QITS_DOMAIN is not set: the Postgres binaries come from Maven Central through registry.qits")
	}
	raw := strings.TrimSpace(os.Getenv("QITS_MAVEN_CENTRAL_URL"))
	if raw == "" {
		raw = "https://registry.qits." + domain + "/artifacts/maven/central"
	}
	u, err = url.Parse(strings.TrimRight(raw, "/"))
	if err == nil && u.User == nil && u.Opaque == "" && u.RawQuery == "" && !u.ForceQuery && u.Fragment == "" {
		switch {
		case u.Scheme == "https" && strings.HasSuffix(u.Hostname(), ".qits."+domain):
			return u, true, nil
		case nodeMirror(u):
			return u, false, nil
		}
	}
	return nil, false, errors.New("QITS_MAVEN_CENTRAL_URL must be an https address under qits.$QITS_DOMAIN " +
		"or a node mirror address http://<IPv4>:<port>/artifacts/registry/<path>")
}

// nodeMirror: http, a private, loopback or link-local IPv4 literal with a
// port, and a clean path under /artifacts/registry/ or /artifacts/mirror/.
func nodeMirror(u *url.URL) bool {
	if u.Scheme != "http" || u.RawPath != "" {
		return false
	}
	ip := net.ParseIP(u.Hostname())
	if ip == nil || ip.To4() == nil || strings.Contains(u.Hostname(), ":") {
		return false
	}
	// The node's own gateway: never an address on the internet.
	if !ip.IsPrivate() && !ip.IsLoopback() && !ip.IsLinkLocalUnicast() {
		return false
	}
	if port, err := strconv.Atoi(u.Port()); err != nil || port < 1 || port > 65535 {
		return false
	}
	for _, prefix := range []string{"/artifacts/registry/", "/artifacts/mirror/"} {
		if rest, ok := strings.CutPrefix(u.Path, prefix); ok && rest != "" {
			return path.Clean(u.Path) == u.Path
		}
	}
	return false
}

// credential is what go itself would send to target: GOAUTH's answer (go
// help goauth). GOAUTH is a ';'-separated list of netrc, off, or a command;
// unset, it is netrc. CI's GOAUTH is a command that answers the platform
// hosts with the run's bearer. "git" entries are not supported and give
// nothing.
// Only an https target can get one.
func credential(target string) (http.Header, error) {
	if u, err := url.Parse(target); err != nil || u.Scheme != "https" {
		return http.Header{}, nil
	}
	setting, ok := os.LookupEnv("GOAUTH")
	if !ok {
		setting = "netrc"
	}
	for _, entry := range strings.Split(setting, ";") {
		words := strings.Fields(entry)
		if len(words) == 0 {
			continue
		}
		switch words[0] {
		case "off":
			return http.Header{}, nil
		case "netrc":
			if h := netrcHeader(target); h != nil {
				return h, nil
			}
		case "git":
		default:
			out, err := exec.Command(words[0], append(words[1:], target)...).Output()
			if err != nil {
				return nil, fmt.Errorf("GOAUTH command %s: %w", words[0], err)
			}
			if h := commandHeader(out, target); h != nil {
				return h, nil
			}
		}
	}
	return http.Header{}, nil
}

// commandHeader reads a GOAUTH command's answer: credential sets of URL
// lines, a blank line, header lines and a blank line. It returns the headers
// of the first set with a URL that is a prefix of target.
func commandHeader(out []byte, target string) http.Header {
	lines := strings.Split(strings.ReplaceAll(string(out), "\r\n", "\n"), "\n")
	for i := 0; i < len(lines); {
		var prefixes []string
		for ; i < len(lines) && strings.TrimSpace(lines[i]) != ""; i++ {
			prefixes = append(prefixes, strings.TrimSpace(lines[i]))
		}
		i++
		header := http.Header{}
		for ; i < len(lines) && strings.TrimSpace(lines[i]) != ""; i++ {
			if k, v, ok := strings.Cut(lines[i], ":"); ok {
				header.Add(strings.TrimSpace(k), strings.TrimSpace(v))
			}
		}
		i++
		for _, p := range prefixes {
			if urlPrefix(p, target) && len(header) > 0 {
				return header
			}
		}
	}
	return nil
}

func urlPrefix(prefix, target string) bool {
	p, err1 := url.Parse(prefix)
	t, err2 := url.Parse(target)
	if err1 != nil || err2 != nil || p.Scheme != t.Scheme || p.Host != t.Host {
		return false
	}
	pp := strings.TrimSuffix(p.Path, "/")
	return t.Path == pp || strings.HasPrefix(t.Path, pp+"/")
}

// netrcHeader is Basic auth from the NETRC file (default ~/.netrc) entry of
// target's host, or nil.
func netrcHeader(target string) http.Header {
	u, err := url.Parse(target)
	if err != nil {
		return nil
	}
	path := os.Getenv("NETRC")
	if path == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil
		}
		path = filepath.Join(home, ".netrc")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	var words []string
	scan := bufio.NewScanner(f)
	for scan.Scan() {
		words = append(words, strings.Fields(scan.Text())...)
	}
	var login, password string
	match := false
	found := func() http.Header {
		req := http.Request{Header: http.Header{}}
		req.SetBasicAuth(login, password)
		return req.Header
	}
	for i := 0; i+1 < len(words); i += 2 {
		switch words[i] {
		case "machine":
			if match && login != "" {
				return found()
			}
			match, login, password = words[i+1] == u.Hostname(), "", ""
		case "login":
			if match {
				login = words[i+1]
			}
		case "password":
			if match {
				password = words[i+1]
			}
		}
	}
	if match && login != "" {
		return found()
	}
	return nil
}
