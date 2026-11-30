package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	pbl "github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/ipfs/go-datastore"
	leveldb "github.com/ipfs/go-ds-leveldb"
	"github.com/ipni/go-indexer-core"
	"github.com/ipni/go-indexer-core/importer"
	"github.com/ipni/go-indexer-core/importer/importhttp"
	coremetrics "github.com/ipni/go-indexer-core/metrics"
	"github.com/ipni/go-indexer-core/store/pebble"
	"github.com/ipni/storetheindex/internal/metrics"
	"github.com/ipni/storetheindex/internal/migrate"
	"github.com/urfave/cli/v2"
)

// listenMigrateStatus opens the listener of the import's status port. Tests
// replace it to learn the port of a listener on port 0.
var listenMigrateStatus = net.Listen

// headerTimeout is how long the import waits for a part's headers
const headerTimeout = time.Minute

// dialTimeout is how long the import waits for a connection to the source,
// and tlsHandshakeTimeout for its TLS handshake
const (
	dialTimeout         = 30 * time.Second
	tlsHandshakeTimeout = 10 * time.Second
)

var MigrateInCmd = &cli.Command{
	Name:  "migrate-in",
	Usage: "Import another indexer's data into this indexer's stores",
	Description: "Imports the data of an existing indexer, available at --source-url, into this " +
		"indexer's datastore at --datastore-dir and value store at --valuestore-dir. Stop every service " +
		"that uses these stores first. Run the command again to resume an import that stopped.",
	Flags: []cli.Flag{
		&cli.StringFlag{
			Name:     "source-url",
			Usage:    "Base URL of the existing indexer to import from",
			Required: true,
		},
		&cli.PathFlag{
			Name:     "token-file",
			Usage:    "File that holds the source's import token",
			Required: true,
		},
		&cli.StringFlag{
			Name:  "datastore-type",
			Usage: "Type of this indexer's datastore, as Datastore.Type in its config: levelds",
			Value: "levelds",
		},
		&cli.PathFlag{
			Name:     "datastore-dir",
			Usage:    "Directory of this indexer's datastore, as Datastore.Dir in its config; a relative path is under the config root",
			Required: true,
		},
		&cli.StringFlag{
			Name:  "valuestore-type",
			Usage: "Type of this indexer's value store, as Indexer.ValueStoreType in its config: pebble",
			Value: "pebble",
		},
		&cli.PathFlag{
			Name:     "valuestore-dir",
			Usage:    "Directory of this indexer's value store, as Indexer.ValueStoreDir in its config; a relative path is under the config root",
			Required: true,
		},
		&cli.PathFlag{
			Name:  "valuestore-options",
			Usage: "Options file that the value store is opened with, so it is written with the same options: for pebble, its options file. Without it, the indexer's own options for its value store",
		},
		&cli.BoolFlag{
			Name: "validate-records",
			Usage: "Delete the records left behind by data that changed on the source during the import. " +
				"It reads every record and can take hours on a large store; without it, those records " +
				"stay until a later cleanup. Turning it off part way through skips the rest of it.",
			Value: true,
		},
		&cli.StringFlag{
			Name:  "status-listen",
			Usage: "host:port of the import's status port: GET /migrate/v1/status, PUT /migrate/v1/workers {\"n\": 16}, GET /metrics. Empty turns it off.",
			Value: "127.0.0.1:3010",
		},
		&cli.DurationFlag{
			Name:  "console-interval",
			Usage: "Time between two lines of the import's progress in the log. 0 turns them off.",
			Value: 30 * time.Second,
		},
		&cli.IntFlag{
			Name:  "workers",
			Usage: "Number of parts copied at once",
			Value: importer.DefaultWorkers,
		},
		&cli.BoolFlag{
			Name:  "no-workers",
			Usage: "Start with no workers: the import copies nothing until PUT /migrate/v1/workers {\"n\": 16} on the status port sets their number. Needs --status-listen; not with --workers.",
		},
		&cli.DurationFlag{
			Name:  "worker-stagger",
			Usage: "Time between the starts of new workers",
			Value: importer.DefaultStagger,
		},
		&cli.DurationFlag{
			Name:  "retry-window",
			Usage: "How long a part may keep failing before the import stops",
			Value: importer.DefaultRetryWindow,
		},
		&cli.StringFlag{
			Name:  "log-level",
			Usage: "Log level of the import's own logs: its progress, warnings and errors",
			Value: "info",
		},
		&cli.StringFlag{
			Name:  "log-level-other",
			Usage: "Log level of the other loggers",
			Value: "error",
		},
		&cli.DurationFlag{
			Name: "idle-timeout",
			Usage: "How long a part may send no data before the import gives up on it and retries it. " +
				"It must be longer than the existing indexer can read without sending an entry",
			Value: importhttp.DefaultIdleTimeout,
		},
		&cli.IntFlag{
			Name: "max-key-bytes",
			Usage: "Most bytes of a key that the import accepts. A longer key stops the import. " +
				"It must be at least the existing indexer's Import.MaxKeyBytes",
			Value: importhttp.DefaultMaxKeyBytes,
		},
	},
	Action: migrateInAction,
}

func migrateInAction(cctx *cli.Context) error {
	if err := setMigrateLogLevels(cctx); err != nil {
		return err
	}
	workers := cctx.Int("workers")
	if workers < 1 || workers > importer.MaxWorkers {
		return fmt.Errorf("--workers must be from 1 to %d", importer.MaxWorkers)
	}
	if cctx.Bool("no-workers") {
		if cctx.IsSet("workers") {
			return errors.New("--no-workers and --workers cannot be used together")
		}
		if cctx.String("status-listen") == "" {
			return errors.New("--no-workers needs --status-listen: PUT /migrate/v1/workers on the status port starts the workers")
		}
		workers = 0
	}

	b, err := os.ReadFile(cctx.Path("token-file"))
	if err != nil {
		return fmt.Errorf("cannot read the import token: %w", err)
	}

	token := strings.TrimSpace(string(b))
	if err := importhttp.CheckToken(token); err != nil {
		return fmt.Errorf("the import token file %s: %w", cctx.Path("token-file"), err)
	}

	src, err := importhttp.NewClient(
		cctx.String("source-url"),
		token,
		// With --no-workers, the client keeps idle connections for the
		// default number of workers
		importhttp.WithHTTPClient(newImportHTTPClient(cctx.Int("workers"))),
		importhttp.WithClientMaxKeyBytes(cctx.Int("max-key-bytes")),
		importhttp.WithClientIdleTimeout(cctx.Duration("idle-timeout")),
	)
	if err != nil {
		return err
	}

	ds, err := openMigrateDatastore(cctx.String("datastore-type"), cctx.Path("datastore-dir"))
	if err != nil {
		return err
	}
	defer func() { _ = ds.Close() }()

	vs, err := openMigrateValueStore(cctx.String("valuestore-type"), cctx.Path("valuestore-dir"), cctx.Path("valuestore-options"))
	if err != nil {
		return err
	}
	defer func() { _ = vs.Close() }()

	if err := checkMigrateStores(cctx.Context, ds, vs.(importer.Source)); err != nil {
		return err
	}

	im := migrate.New(ds, src, vs.(importer.Target), cctx.Bool("validate-records"),
		importer.WithWorkers(workers),
		importer.WithStagger(cctx.Duration("worker-stagger")),
		importer.WithRetryWindow(cctx.Duration("retry-window")))
	if addr := cctx.String("status-listen"); addr != "" {
		l, err := listenMigrateStatus("tcp", addr)
		if err != nil {
			return fmt.Errorf("cannot listen for the import's status: %w", err)
		}
		srv := &http.Server{Handler: newMigrateStatusHandler(im), ReadHeaderTimeout: time.Minute}
		go func() { _ = srv.Serve(l) }()
		defer func() { _ = srv.Close() }()
		log.Infow("Import status listening", "addr", l.Addr())
		if workers == 0 {
			log.Infow("The import has no workers; it copies nothing until PUT /migrate/v1/workers sets their number",
				"url", fmt.Sprintf("http://%s%sworkers", l.Addr(), migrateStatusPath))
		}
	}
	if interval := cctx.Duration("console-interval"); interval > 0 {
		ctx, cancel := context.WithCancel(cctx.Context)
		defer cancel()
		go logMigrateStatus(ctx, im, interval)
	}

	log.Infow("Importing", "source", cctx.String("source-url"))
	err = im.Run(cctx.Context)
	if err != nil {
		return fmt.Errorf("the import stopped; run it again to resume: %w", err)
	}
	// The import wrote this version's keys, so the datastore is marked with
	// it, and the daemon's first start has nothing to upgrade. A run that
	// fails here leaves a done import, whose next run stores it.
	if err := ds.Put(cctx.Context, datastore.NewKey(dsInfoPrefix+dsVersionKey), []byte(dsVersion)); err != nil {
		return fmt.Errorf("cannot store the datastore version: %w", err)
	}

	log.Info("Import done")
	return nil
}

// newImportHTTPClient returns the HTTP client of an import with workers
// workers. It speaks HTTP/1.1 only, so that each part in flight has a TCP
// connection of its own: HTTP/2 would carry every part over one connection,
// whose congestion window would limit them all. It keeps a connection per
// worker between parts.
func newImportHTTPClient(workers int) *http.Client {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	return &http.Client{Transport: &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: dialTimeout}).DialContext,
		TLSHandshakeTimeout:   tlsHandshakeTimeout,
		ResponseHeaderTimeout: headerTimeout,
		MaxIdleConnsPerHost:   workers,
		Protocols:             &protocols,
	}}
}

// migrateStatusPath is the path prefix of an import's status and control on
// its status port
const migrateStatusPath = "/migrate/v1/"

// newMigrateStatusHandler returns the handler of an import's status port:
// GET /migrate/v1/status returns im's status as JSON, PUT
// /migrate/v1/workers with {"n": n} sets its number of workers, and
// /metrics serves the import's metrics
func newMigrateStatusHandler(im *migrate.Import) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+migrateStatusPath+"status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(im.Status())
	})
	mux.HandleFunc("PUT "+migrateStatusPath+"workers", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			N *int `json:"n"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<10)).Decode(&req); err != nil || req.N == nil {
			http.Error(w, `the body must be {"n": <number of workers>}`, http.StatusBadRequest)
			return
		}
		if err := im.SetWorkers(*req.N); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.Handle("/metrics", migrateMetricsHandler())
	return mux
}

// migrateMetricsHandler serves the import's metrics. It is made once per
// process: each metrics.Start adds an exporter of the same metrics to the
// default Prometheus registry, and two would fail every scrape.
var migrateMetricsHandler = sync.OnceValue(func() http.Handler {
	return metrics.Start(slices.Concat(coremetrics.ImportViews, migrate.Views))
})

// logMigrateStatus logs a line of im's progress every interval until ctx
// ends
func logMigrateStatus(ctx context.Context, im *migrate.Import, interval time.Duration) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
		st := im.Status()
		var step string
		for _, s := range st.Steps {
			if s.State == "running" {
				step = s.Name
			}
		}
		if st.Running == nil {
			log.Infow("Import progress", "step", step)
			continue
		}
		r := st.Running
		kv := []any{"step", step, "entries", r.Entries, "bytes", r.Bytes,
			"partsWritten", r.PartsWritten, "partsInFlight", r.PartsInFlight, "retries", r.Retries,
			"workers", r.Workers, "workersRunning", r.WorkersRunning}
		if r.LastRetryError != "" {
			kv = append(kv, "lastRetryError", r.LastRetryError)
		}
		log.Infow("Import progress", kv...)
	}
}

// checkMigrateStores refuses stores that hold any data when no import into
// them has started, so that an import never writes over an indexer's own
// data: an indexer's stores must be wiped before an import into them. A
// started import resumes into the stores it wrote. vs is the value store,
// read through its import source.
func checkMigrateStores(ctx context.Context, ds datastore.Batching, vs importer.Source) error {
	st, err := migrate.LoadState(ctx, ds)
	if err != nil || !st.Started.IsZero() {
		return err
	}
	key, err := firstKey(ctx, ds)
	if err != nil {
		return err
	}
	if key != "" {
		return fmt.Errorf("the datastore already holds data, such as %s; an import starts with empty stores", key)
	}
	for _, kind := range pebble.Kinds {
		// The first entry of the kind's first part, if any, is data
		found, err := func() (bool, error) {
			_, stream, err := vs.OpenStream(ctx, kind, nil, nil, 0)
			if err != nil {
				return false, err
			}
			defer func() { _ = stream.Close() }()
			for _, err := range stream.All() {
				return err == nil, err
			}
			return false, nil
		}()
		if err != nil {
			return fmt.Errorf("cannot read the value store: %w", err)
		}
		if found {
			return fmt.Errorf("the value store already holds data, such as its %s; an import starts with empty stores", kind)
		}
	}
	return nil
}

// openMigrateDatastore opens the datastore of type dsType at dir, which an
// import writes into
func openMigrateDatastore(dsType, dir string) (datastore.Batching, error) {
	switch dsType {
	case "levelds":
		dir, err := migrateStoreDir(dir)
		if err != nil {
			return nil, err
		}
		ds, err := leveldb.NewDatastore(dir, nil)
		if err != nil {
			return nil, fmt.Errorf("cannot open the datastore at %s: %w", dir, err)
		}
		return ds, nil
	default:
		return nil, fmt.Errorf("an import cannot write a datastore of type %q; supported: levelds", dsType)
	}
}

// openMigrateValueStore opens the value store of type vsType at dir, with
// the options file at optionsPath when it is not empty, which an import
// writes into
func openMigrateValueStore(vsType, dir, optionsPath string) (indexer.Interface, error) {
	switch vsType {
	case "pebble":
		opts, err := readPebbleOptions(optionsPath)
		if err != nil {
			return nil, err
		}
		dir, err := migrateStoreDir(dir)
		if err != nil {
			return nil, err
		}
		vs, err := pebble.New(dir, opts)
		if err != nil {
			return nil, fmt.Errorf("cannot open the value store at %s: %w", dir, err)
		}
		return vs, nil
	default:
		return nil, fmt.Errorf("an import cannot write a value store of type %q; supported: pebble", vsType)
	}
}

// readPebbleOptions returns the pebble options of the options file at
// path, over pebble's defaults, or the daemon's options with the default
// Indexer config when path is empty. Either way it has no minimum time
// between syncs of the log: the import syncs it at each progress report,
// which would otherwise wait for it, and the setting changes nothing in how
// the data is laid out.
func readPebbleOptions(path string) (*pbl.Options, error) {
	var opts *pbl.Options
	if path == "" {
		opts = defaultPebbleOptions()
	} else {
		var err error
		if opts, err = parsePebbleOptions(path); err != nil {
			return nil, err
		}
	}
	opts.WALMinSyncInterval = nil
	return opts, nil
}

// parsePebbleOptions returns the pebble options of the options file at
// path, over pebble's defaults
func parsePebbleOptions(path string) (*pbl.Options, error) {
	opts := &pbl.Options{}
	opts.EnsureDefaults()
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("cannot read the pebble options: %w", err)
	}
	err = opts.Parse(string(b), &pbl.ParseHooks{
		NewFilterPolicy: func(name string) (pbl.FilterPolicy, error) {
			switch name {
			case "none":
				return nil, nil
			case "rocksdb.BuiltinBloomFilter":
				return bloom.FilterPolicy(10), nil
			default:
				return nil, fmt.Errorf("unknown filter policy: %s", name)
			}
		},
		SkipUnknown: func(name, value string) bool {
			log.Errorw("Unknown pebble option", "name", name, "value", value)
			return true
		},
	})
	if err != nil {
		return nil, fmt.Errorf("cannot parse the pebble options: %w", err)
	}
	return opts, nil
}
