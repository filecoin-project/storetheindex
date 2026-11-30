package command

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ipfs/go-datastore"
	leveldb "github.com/ipfs/go-ds-leveldb"
	logging "github.com/ipfs/go-log/v2"
	"github.com/ipfs/go-test/random"
	"github.com/ipni/go-indexer-core"
	"github.com/ipni/go-indexer-core/importer"
	"github.com/ipni/go-indexer-core/importer/importertest"
	"github.com/ipni/go-indexer-core/importer/importhttp"
	"github.com/ipni/go-indexer-core/store/pebble"
	"github.com/ipni/storetheindex/config"
	"github.com/ipni/storetheindex/internal/dskey"
	"github.com/ipni/storetheindex/internal/dsstream"
	"github.com/ipni/storetheindex/internal/migrate"
	"github.com/ipni/storetheindex/server/importsender"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
	"go.uber.org/zap/zapcore"
)

// testMigrateIn runs the migrate-in command with args
func testMigrateIn(t *testing.T, args ...string) error {
	app := &cli.App{Name: "storetheindex", Commands: []*cli.Command{MigrateInCmd}}
	return app.RunContext(t.Context(), append([]string{"storetheindex", "migrate-in"}, args...))
}

// testServe starts s, closed when the test ends
func testServe(t *testing.T, s *importhttp.Server) string {
	go func() { _ = s.Serve() }()
	t.Cleanup(func() { _ = s.Close() })
	return s.URL()
}

func TestMigrateIn(t *testing.T) {
	const token = "secret"
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte(token+"\n"), 0o600))

	// The source's datastore and value store, each behind its own sender,
	// and one URL that routes each group of kinds to its sender by path
	// prefix, as an ingress does
	srcDS, err := leveldb.NewDatastore(filepath.Join(dir, "src-ds"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = srcDS.Close() })
	for i, c := range random.Cids(500) {
		require.NoError(t, srcDS.DB.Put([]byte(dskey.AdProcessedPrefix+c.String()), []byte{dskey.AdMarkerProcessed}, nil))
		require.NoError(t, srcDS.DB.Put([]byte(dskey.ProviderInfoPath+fmt.Sprintf("/provider-%d", i)), []byte("info"), nil))
	}
	dsSender, err := importsender.New("127.0.0.1:0", srcDS, token, 16<<10, 0)
	require.NoError(t, err)

	srcVals, err := pebble.New(filepath.Join(dir, "src-pebble"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = srcVals.Close() })
	for _, p := range random.Peers(3) {
		require.NoError(t, srcVals.Put(indexer.Value{ProviderID: p, ContextID: []byte("ctx"), MetadataBytes: []byte("md")}, random.Multihashes(1000)...))
	}
	require.NoError(t, srcVals.Flush())
	sources := make(map[importer.Kind]importer.Source)
	for _, kind := range pebble.Kinds {
		sources[kind] = srcVals.(importer.Source)
	}
	h, err := importhttp.NewSender(sources, token, importhttp.WithPartBytes(16<<10))
	require.NoError(t, err)
	valSender, err := importhttp.Listen("127.0.0.1:0", h)
	require.NoError(t, err)

	// The proxy is full duplex, as in dsstream's TestImportOverHTTP: a Go
	// server otherwise closes a request's body once the response starts,
	// which now and then cuts a part, and the import retries it
	mux := http.NewServeMux()
	route := func(prefix, to string) {
		u, err := url.Parse(to)
		require.NoError(t, err)
		proxy := httputil.NewSingleHostReverseProxy(u)
		proxy.FlushInterval = -1
		mux.HandleFunc(importhttp.PartPath+prefix, func(w http.ResponseWriter, r *http.Request) {
			_ = http.NewResponseController(w).EnableFullDuplex()
			proxy.ServeHTTP(w, r)
		})
	}
	route("ds/", testServe(t, dsSender))
	route("vs/", testServe(t, valSender))
	source := httptest.NewServer(mux)
	t.Cleanup(source.Close)

	dstDSDir, dstPebbleDir := filepath.Join(dir, "dst-ds"), filepath.Join(dir, "dst-pebble")
	args := []string{
		"--source-url", source.URL,
		"--token-file", tokenFile,
		"--datastore-dir", dstDSDir,
		"--valuestore-dir", dstPebbleDir,
		"--worker-stagger", "0",
		"--console-interval", "1ms",
	}

	// The import starts with no workers and copies nothing until the status
	// port sets their number
	statusAddr := testStatusAddr(t)
	ran := make(chan error, 1)
	go func() {
		ran <- testMigrateIn(t, append(slices.Clone(args), "--no-workers", "--status-listen", "127.0.0.1:0")...)
	}()
	statusURL := "http://" + <-statusAddr + migrateStatusPath
	var st migrate.Status
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		resp, err := http.Get(statusURL + "status")
		if !assert.NoError(c, err) {
			return
		}
		defer resp.Body.Close()
		assert.NoError(c, json.NewDecoder(resp.Body).Decode(&st))
		assert.NotNil(c, st.Running)
	}, 10*time.Second, 10*time.Millisecond)
	require.Zero(t, st.Running.Workers)
	require.Zero(t, st.Running.PartsWritten)
	req, err := http.NewRequest(http.MethodPut, statusURL+"workers", strings.NewReader(`{"n": 4}`))
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	require.NoError(t, <-ran)

	// A done import does nothing again
	require.NoError(t, testMigrateIn(t, append(args, "--workers", "4", "--status-listen", "127.0.0.1:0")...))

	// The destination stores hold the source's entries
	dstDS, err := leveldb.NewDatastore(dstDSDir, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = dstDS.Close() })
	dstVals, err := pebble.New(dstPebbleDir, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = dstVals.Close() })
	rng := rand.New(rand.NewPCG(1, 2))
	entries := func(src importer.Source, kind importer.Kind) []importer.Entry {
		return importertest.Entries(importertest.ReadParts(t, rng, src, kind, 0))
	}
	for _, kind := range dsstream.Kinds {
		require.Equal(t, entries(dsstream.NewSource(srcDS), kind), entries(dsstream.NewSource(dstDS), kind), kind)
	}
	// The datastore has this version, so the daemon does not upgrade it
	version, err := dstDS.Get(t.Context(), datastore.NewKey(dsInfoPrefix+dsVersionKey))
	require.NoError(t, err)
	require.Equal(t, dsVersion, string(version))
	for _, kind := range pebble.Kinds {
		want := entries(srcVals.(importer.Source), kind)
		require.NotEmpty(t, want, kind)
		require.Equal(t, want, entries(dstVals.(importer.Source), kind), kind)
	}
}

// testStatusAddr makes migrate-in send the address of each status port it
// listens on, until the test ends
func testStatusAddr(t *testing.T) <-chan string {
	addrs := make(chan string, 1)
	t.Cleanup(func() { listenMigrateStatus = net.Listen })
	listenMigrateStatus = func(network, addr string) (net.Listener, error) {
		l, err := net.Listen(network, addr)
		if err == nil {
			select {
			case addrs <- l.Addr().String():
			default:
			}
		}
		return l, err
	}
	return addrs
}

func TestMigrateInArgs(t *testing.T) {
	dir := t.TempDir()
	empty := filepath.Join(dir, "empty")
	require.NoError(t, os.WriteFile(empty, []byte(" \n"), 0o600))
	base := []string{"--source-url", "http://127.0.0.1:1",
		"--datastore-dir", filepath.Join(dir, "ds"), "--valuestore-dir", filepath.Join(dir, "pebble")}

	require.ErrorContains(t, testMigrateIn(t, append(base, "--token-file", empty)...), "empty")
	twoLines := filepath.Join(dir, "two-lines")
	require.NoError(t, os.WriteFile(twoLines, []byte("old\nnew\n"), 0o600))
	require.ErrorContains(t, testMigrateIn(t, append(base, "--token-file", twoLines)...), "not printable ASCII")
	require.ErrorContains(t, testMigrateIn(t, append(base, "--token-file", filepath.Join(dir, "missing"))...), "token")
	require.ErrorContains(t, testMigrateIn(t, append(base, "--token-file", empty, "--workers", "-1")...), "--workers")
	require.ErrorContains(t, testMigrateIn(t, append(base, "--token-file", empty, "--workers", "0")...), "--workers")
	require.ErrorContains(t, testMigrateIn(t, append(base, "--token-file", empty, "--no-workers", "--workers", "4")...), "together")
	require.ErrorContains(t, testMigrateIn(t, append(base, "--token-file", empty, "--no-workers", "--status-listen", "")...), "--status-listen")
	token := filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(token, []byte("secret"), 0o600))
	require.ErrorContains(t, testMigrateIn(t, append(base, "--token-file", token, "--valuestore-options", filepath.Join(dir, "missing"))...), "pebble options")
	// A store directory that is a file does not open
	for _, flag := range []string{"--datastore-dir", "--valuestore-dir"} {
		args := slices.Clone(base)
		args[slices.Index(args, flag)+1] = token
		require.ErrorContains(t, testMigrateIn(t, append(args, "--token-file", token)...), "cannot open")
	}
	// A status port that cannot listen
	require.ErrorContains(t, testMigrateIn(t, append(base, "--token-file", token, "--status-listen", "256.0.0.1:1")...), "status")
	// A sender that does not answer stops the import after the retry
	// window
	err := testMigrateIn(t, append(base, "--token-file", token, "--retry-window", "1ms", "--worker-stagger", "0")...)
	require.ErrorContains(t, err, "run it again to resume")
	// Store types that an import cannot write
	require.ErrorContains(t, testMigrateIn(t, append(base, "--token-file", token, "--datastore-type", "badger")...), "supported: levelds")
	require.ErrorContains(t, testMigrateIn(t, append(base, "--token-file", token, "--valuestore-type", "memory")...), "supported: pebble")
	args := slices.Clone(base)
	args[slices.Index(args, "--source-url")+1] = "http://%"
	require.ErrorContains(t, testMigrateIn(t, append(args, "--token-file", token)...), "URL")
	require.ErrorContains(t, testMigrateIn(t, append(base, "--token-file", token, "--max-key-bytes", "0")...), "key limit")
}

// TestMigrateInRelativeDirs checks that relative store directories are
// under the config root, where the daemon opens them
func TestMigrateInRelativeDirs(t *testing.T) {
	root := t.TempDir()
	t.Setenv(config.EnvDir, root)
	cwd := t.TempDir()
	t.Chdir(cwd)
	token := filepath.Join(cwd, "token")
	require.NoError(t, os.WriteFile(token, []byte("secret"), 0o600))

	// The sender does not answer, so the import stops after it opened
	// the stores
	err := testMigrateIn(t, "--source-url", "http://127.0.0.1:1", "--token-file", token,
		"--datastore-dir", "datastore", "--valuestore-dir", "valuestore",
		"--retry-window", "1ms", "--worker-stagger", "0")
	require.ErrorContains(t, err, "run it again to resume")
	require.DirExists(t, filepath.Join(root, "datastore"))
	require.DirExists(t, filepath.Join(root, "valuestore"))
	require.NoDirExists(t, filepath.Join(cwd, "datastore"))
	require.NoDirExists(t, filepath.Join(cwd, "valuestore"))

	require.ErrorContains(t, testMigrateIn(t, "--source-url", "http://127.0.0.1:1", "--token-file", token,
		"--datastore-dir", "", "--valuestore-dir", "valuestore"), "empty")
}

func TestReadPebbleOptions(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		return path
	}

	// Without a file, the daemon's options with the default config
	opts, err := readPebbleOptions("")
	require.NoError(t, err)
	require.Equal(t, 1000, opts.L0StopWritesThreshold)
	require.NotNil(t, opts.Levels[0].FilterPolicy)
	require.Nil(t, opts.WALMinSyncInterval)

	opts, err = readPebbleOptions(write("options", `
[Options]
  l0_compaction_threshold=7
  not_an_option=1
[Level "0"]
  filter_policy=rocksdb.BuiltinBloomFilter
[Level "1"]
  filter_policy=none
`))
	require.NoError(t, err)
	require.Equal(t, 7, opts.L0CompactionThreshold)
	require.NotNil(t, opts.Levels[0].FilterPolicy)
	require.Nil(t, opts.WALMinSyncInterval)

	_, err = readPebbleOptions(write("bad-filter", "[Level \"0\"]\n  filter_policy=other\n"))
	require.ErrorContains(t, err, "unknown filter policy")
	_, err = readPebbleOptions(write("bad", "not options"))
	require.ErrorContains(t, err, "cannot parse")
}

// TestImportHTTPClient checks that the import's client speaks HTTP/1.1 to a
// server that offers HTTP/2
func TestImportHTTPClient(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, r.Proto)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)

	c := newImportHTTPClient(4)
	c.Transport.(*http.Transport).TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig
	resp, err := c.Get(srv.URL)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "HTTP/1.1", string(body))

	// The server's own client does use HTTP/2
	resp2, err := srv.Client().Get(srv.URL)
	require.NoError(t, err)
	defer func() { _ = resp2.Body.Close() }()
	require.Equal(t, 2, resp2.ProtoMajor)
}

func TestMigrateStatusHandler(t *testing.T) {
	ds, err := leveldb.NewDatastore(t.TempDir(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ds.Close() })
	srv := httptest.NewServer(newMigrateStatusHandler(migrate.New(ds, nil, nil, true)))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + migrateStatusPath + "status")
	require.NoError(t, err)
	var st migrate.Status
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&st))
	require.NoError(t, resp.Body.Close())
	require.Len(t, st.Steps, 9)
	require.Equal(t, "pending", st.Steps[0].State)

	put := func(body string) int {
		req, err := http.NewRequest(http.MethodPut, srv.URL+migrateStatusPath+"workers", strings.NewReader(body))
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		return resp.StatusCode
	}
	require.Equal(t, http.StatusNoContent, put(`{"n": 4}`))
	for _, body := range []string{`{}`, `not json`, `{"n": -1}`} {
		require.Equal(t, http.StatusBadRequest, put(body), body)
	}

	resp, err = http.Get(srv.URL + "/metrics")
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
	require.Contains(t, string(body), "migrate_workers")
}

// TestMigrateInLogLevels checks that migrate-in logs its own info lines by
// default, keeps a level from the environment, and refuses a bad level
func TestMigrateInLogLevels(t *testing.T) {
	enabled := func(name string) bool {
		return logging.Logger(name).Desugar().Core().Enabled(zapcore.InfoLevel)
	}
	t.Cleanup(func() { _ = logging.SetLogLevel("*", "error") })
	// --workers 0 fails after the levels are set
	dir := t.TempDir()
	args := []string{"--source-url", "http://127.0.0.1:1", "--token-file", filepath.Join(dir, "token"),
		"--datastore-dir", filepath.Join(dir, "ds"), "--valuestore-dir", filepath.Join(dir, "pebble"), "--workers", "0"}

	t.Setenv("GOLOG_LOG_LEVEL", "")
	require.NoError(t, logging.SetLogLevel("*", "error"))
	require.ErrorContains(t, testMigrateIn(t, args...), "--workers")
	require.True(t, enabled("indexer/migrate"))
	require.True(t, enabled("indexer"))
	require.False(t, enabled("store/pebble"))

	// A level from the environment is kept
	t.Setenv("GOLOG_LOG_LEVEL", "error")
	require.NoError(t, logging.SetLogLevel("*", "error"))
	require.ErrorContains(t, testMigrateIn(t, args...), "--workers")
	require.False(t, enabled("indexer/migrate"))

	// unless a flag is given
	require.ErrorContains(t, testMigrateIn(t, append(args, "--log-level", "info")...), "--workers")
	require.True(t, enabled("indexer/migrate"))

	require.ErrorContains(t, testMigrateIn(t, append(args, "--log-level", "loud")...), "--log-level")
}

// TestMigrateInStalledSource checks that a source that sends a part's
// headers and then nothing stops the import after the retry window
func TestMigrateInStalledSource(t *testing.T) {
	stalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	}))
	defer stalled.Close()
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(token, []byte("secret"), 0o600))
	err := testMigrateIn(t, "--source-url", stalled.URL, "--token-file", token,
		"--datastore-dir", filepath.Join(dir, "ds"), "--valuestore-dir", filepath.Join(dir, "pebble"),
		"--status-listen", "", "--idle-timeout", "50ms", "--retry-window", "300ms", "--worker-stagger", "0")
	require.ErrorContains(t, err, "the sender sent no data for 50ms")
	require.ErrorContains(t, err, "run it again to resume")
}

// TestMigrateInNonEmptyStores checks that an import that has not started
// refuses stores that hold data, and that a started one resumes into them
func TestMigrateInNonEmptyStores(t *testing.T) {
	ctx := t.Context()
	newStores := func(t *testing.T, ds func(*leveldb.Datastore), vs func(indexer.Interface)) []string {
		dir := t.TempDir()
		token := filepath.Join(dir, "token")
		require.NoError(t, os.WriteFile(token, []byte("secret"), 0o600))
		dsDir, vsDir := filepath.Join(dir, "ds"), filepath.Join(dir, "pebble")
		d, err := leveldb.NewDatastore(dsDir, nil)
		require.NoError(t, err)
		ds(d)
		require.NoError(t, d.Close())
		v, err := pebble.New(vsDir, nil)
		require.NoError(t, err)
		vs(v)
		require.NoError(t, v.Close())
		// The source does not answer: an import that starts stops after
		// the retry window
		return []string{"--source-url", "http://127.0.0.1:1", "--token-file", token,
			"--datastore-dir", dsDir, "--valuestore-dir", vsDir,
			"--status-listen", "", "--retry-window", "1ms", "--worker-stagger", "0"}
	}
	put := func(key, value string) func(*leveldb.Datastore) {
		return func(d *leveldb.Datastore) {
			require.NoError(t, d.Put(ctx, datastore.NewKey(key), []byte(value)))
		}
	}
	noDS := func(*leveldb.Datastore) {}
	noVS := func(indexer.Interface) {}
	withValue := func(v indexer.Interface) {
		require.NoError(t, v.Put(indexer.Value{ProviderID: random.Peers(1)[0], ContextID: []byte("ctx"), MetadataBytes: []byte("md")}, random.Multihashes(1)...))
	}
	started := func(d *leveldb.Datastore) {
		put(dskey.SyncPrefix+"publisher", "ad")(d)
		put(dskey.MigrateState, `{"started":"2026-11-26T10:00:00Z","steps":[`+
			`{"name":"sync"},{"name":"adProcessed"},{"name":"adSkipReason"},{"name":"providers"},{"name":"syncRecheck"},`+
			`{"name":"records"},{"name":"contextMap"},{"name":"validate"},{"name":"multihashes"}]}`)(d)
	}

	for _, tc := range []struct {
		name string
		ds   func(*leveldb.Datastore)
		vs   func(indexer.Interface)
		err  string
	}{
		{"datastore with data", put(dskey.SyncPrefix+"publisher", "ad"), noVS, "the datastore already holds data, such as /sync/publisher"},
		{"value store with data", noDS, withValue, "the value store already holds data"},
		{"only the datastore version", put(dsInfoPrefix+dsVersionKey, dsVersion), noVS, "the datastore already holds data, such as /dsInfo/version"},
		{"empty stores", noDS, noVS, ""},
		{"started import", started, withValue, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := testMigrateIn(t, newStores(t, tc.ds, tc.vs)...)
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			// The import starts, and stops at the source that does not answer
			require.ErrorContains(t, err, "run it again to resume")
		})
	}
}
