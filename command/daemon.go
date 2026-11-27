package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	pbl "github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/ipfs/boxo/bootstrap"
	"github.com/ipfs/boxo/peering"
	"github.com/ipfs/go-datastore"
	leveldb "github.com/ipfs/go-ds-leveldb"
	logging "github.com/ipfs/go-log/v2"
	"github.com/ipni/go-indexer-core"
	"github.com/ipni/go-indexer-core/cache"
	"github.com/ipni/go-indexer-core/cache/radixcache"
	"github.com/ipni/go-indexer-core/engine"
	"github.com/ipni/go-indexer-core/importer/importhttp"
	"github.com/ipni/go-indexer-core/store/dhstore"
	"github.com/ipni/go-indexer-core/store/memory"
	"github.com/ipni/go-indexer-core/store/pebble"
	"github.com/ipni/go-libipni/mautil"
	"github.com/ipni/relayx"
	"github.com/ipni/storetheindex/config"
	"github.com/ipni/storetheindex/internal/fsutil"
	"github.com/ipni/storetheindex/internal/ingest"
	"github.com/ipni/storetheindex/internal/migrate"
	"github.com/ipni/storetheindex/internal/registry"
	"github.com/ipni/storetheindex/internal/revision"
	httpadmin "github.com/ipni/storetheindex/server/admin"
	"github.com/ipni/storetheindex/server/carmirror"
	httpfind "github.com/ipni/storetheindex/server/find"
	"github.com/ipni/storetheindex/server/importsender"
	httpingest "github.com/ipni/storetheindex/server/ingest"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/gologshim"
	"github.com/multiformats/go-multiaddr"
	"github.com/urfave/cli/v2"
)

func init() {
	// Set go-log's slog handler as the application-wide default. This ensures
	// all slog-based logging uses go-log's formatting.
	slog.SetDefault(slog.New(logging.SlogHandler()))

	// Wire go-log's slog bridge to go-libp2p's gologshim. This provides
	// go-libp2p loggers with the "logger" attribute for per-subsystem level
	// control.
	gologshim.SetDefaultHandler(logging.SlogHandler())
}

// Recognized valuestore type names.
const (
	vstoreDHStore = "dhstore"
	vstoreMemory  = "memory"
	vstorePebble  = "pebble"
	vstoreRelayx  = "relayx"
)

var log = logging.Logger("indexer")

var (
	ErrDaemonStart = errors.New("daemon did not start correctly")
	ErrDaemonStop  = errors.New("daemon did not stop correctly")
)

var DaemonCmd = &cli.Command{
	Name:   "daemon",
	Usage:  "Start a network indexer daemon",
	Flags:  daemonFlags,
	Action: daemonAction,
}

var daemonFlags = []cli.Flag{
	cacheSizeFlag,
	listenAdminFlag,
	listenFindFlag,
	listenIngestFlag,
	listenP2PFlag,
	listenCarMirrorFlag,
	&cli.BoolFlag{
		Name:  "force-incomplete-migration",
		Usage: "Start even when an import into this indexer (migrate-in) started and is not done. Its data is then incomplete.",
	},
	&cli.BoolFlag{
		Name:     "watch-config",
		Usage:    "Watch for changes to config file and automatically reload",
		EnvVars:  []string{"STORETHEINDEX_WATCH_CONFIG"},
		Value:    true,
		Required: false,
	},
}

func daemonAction(cctx *cli.Context) error {
	cfg, err := loadConfig("")
	if err != nil {
		if errors.Is(err, config.ErrNotInitialized) {
			fmt.Fprintln(os.Stderr, "storetheindex is not initialized")
			fmt.Fprintln(os.Stderr, "To initialize, run the command: ./storetheindex init")
			os.Exit(1)
		}
		return err
	}

	err = setLoggingConfig(cfg.Logging)
	if err != nil {
		return err
	}

	revision.Log(log, cctx.App.Version)

	// Before any store opens, so that nothing writes to stores that hold
	// part of an import
	if err = checkMigration(cctx.Context, cfg.Datastore, cctx.Bool("force-incomplete-migration")); err != nil {
		return err
	}

	var freezeDirs []string

	// Create a valuestore of the configured type.
	valueStore, minKeyLen, vsDir, err := createValueStore(cctx.Context, cfg.Indexer)
	if err != nil {
		return err
	}
	log.Info("Valuestore initialized")

	// If the value store requires a minimum key length, make sure the
	// ingester is configured with at least the minimum.
	if minKeyLen > cfg.Ingest.MinimumKeyLength {
		cfg.Ingest.MinimumKeyLength = minKeyLen
	}
	if vsDir != "" {
		freezeDirs = append(freezeDirs, vsDir)
	}

	if cfg.Datastore.Dir == cfg.Datastore.TmpDir {
		return fmt.Errorf("configuration cannot have same value for Datastore.Dir and Datastore.TmpDir")
	}

	// Create datastore
	dstore, dsDir, err := createDatastore(cctx.Context, cfg.Datastore.Dir, cfg.Datastore.Type, false)
	if err != nil {
		return err
	}
	defer dstore.Close()
	err = updateDatastore(cctx.Context, dstore)
	if err != nil {
		return fmt.Errorf("cannot update datastore: %w", err)
	}
	freezeDirs = append(freezeDirs, dsDir)

	// Create datastore for temporary ad data.
	dsTmp, dsTmpDir, err := createDatastore(cctx.Context, cfg.Datastore.TmpDir, cfg.Datastore.TmpType, cfg.Datastore.RemoveTmpAtStart)
	if err != nil {
		return err
	}
	defer dsTmp.Close()
	err = cleanupDTTempData(cctx.Context, dsTmp)
	if err != nil {
		return err
	}
	freezeDirs = append(freezeDirs, dsTmpDir)

	if cfg.Indexer.UnfreezeOnStart {
		unfrozen, err := registry.Unfreeze(cctx.Context, freezeDirs, cfg.Indexer.FreezeAtPercent, dstore)
		if err != nil {
			return fmt.Errorf("cannot unfreeze registry: %w", err)
		}
		err = ingest.Unfreeze(unfrozen, dstore)
		if err != nil {
			return fmt.Errorf("cannot unfreeze ingester: %w", err)
		}
		log.Info("Indexer reverted to unfrozen state")
	}

	// Create result cache
	var resultCache cache.Interface
	cacheSize := int(cctx.Int64("cachesize"))
	if cacheSize == 0 {
		cacheSize = cfg.Indexer.CacheSize
	}
	if cacheSize > 0 {
		resultCache = radixcache.New(cacheSize)
		log.Infow("Result cache enabled", "size", cacheSize)
	} else {
		log.Info("Result cache disabled")
	}

	// Create indexer core
	indexerCore := engine.New(valueStore, engine.WithCache(resultCache))

	// Create registry
	reg, err := registry.New(cctx.Context, cfg.Discovery, dstore,
		registry.WithFreezer(freezeDirs, cfg.Indexer.FreezeAtPercent))
	if err != nil {
		return fmt.Errorf("cannot create provider registry: %s", err)
	}
	defer reg.Close()

	// Create find HTTP server
	var findSvr *httpfind.Server
	findAddr := cfg.Addresses.Finder
	if cctx.String("listen-finder") != "" {
		findAddr = cctx.String("listen-finder")
	}
	if findAddr != "" && findAddr != "none" {
		findNetAddr, err := mautil.MultiaddrStringToNetAddr(findAddr)
		if err != nil {
			return fmt.Errorf("bad find address %s: %s", findAddr, err)
		}
		findSvr, err = httpfind.New(findNetAddr.String(), indexerCore, reg,
			httpfind.WithReadTimeout(time.Duration(cfg.Finder.ApiReadTimeout)),
			httpfind.WithWriteTimeout(time.Duration(cfg.Finder.ApiWriteTimeout)),
			httpfind.WithMaxConnections(cfg.Finder.MaxConnections),
			httpfind.WithHomepage(cfg.Finder.Webpage),
			httpfind.WithVersion(cctx.App.Version),
		)
		if err != nil {
			return err
		}
	}

	var (
		ingester       *ingest.Ingester
		p2pHost        host.Host
		peeringService *peering.PeeringService
	)

	peerID, privKey, err := cfg.Identity.Decode()
	if err != nil {
		return err
	}

	// Create libp2p host and servers.
	p2pAddr := cfg.Addresses.P2PAddr
	if cctx.String("listen-p2p") != "" {
		p2pAddr = cctx.String("listen-p2p")
	}
	if p2pAddr != "" && p2pAddr != "none" {
		p2pmaddr, err := multiaddr.NewMultiaddr(p2pAddr)
		if err != nil {
			return fmt.Errorf("bad p2p address %s: %s", p2pAddr, err)
		}
		p2pOpts := []libp2p.Option{
			// Use the keypair generated during init
			libp2p.Identity(privKey),
			// Listen at specific address
			libp2p.ListenAddrs(p2pmaddr),
		}
		if cfg.Addresses.NoResourceManager {
			log.Info("libp2p resource manager disabled")
			p2pOpts = append(p2pOpts, libp2p.ResourceManager(&network.NullResourceManager{}))
		}

		p2pHost, err = libp2p.New(p2pOpts...)
		if err != nil {
			return err
		}
		defer p2pHost.Close()

		// Do not resend direct announce messages if using an assigner service.
		if cfg.Discovery.UseAssigner {
			cfg.Ingest.ResendDirectAnnounce = false
		}

		// Initialize ingester.
		ingester, err = ingest.NewIngester(cfg.Ingest, p2pHost, indexerCore, reg, dstore, dsTmp)
		if err != nil {
			return err
		}

		// If there are bootstrap peers and bootstrapping is enabled, then try to
		// connect to the minimum set of peers.  This connects the indexer to other
		// nodes in the gossip mesh, allowing it to receive advertisements from
		// providers.
		if len(cfg.Bootstrap.Peers) != 0 && cfg.Bootstrap.MinimumPeers != 0 {
			addrs, err := cfg.Bootstrap.PeerAddrs()
			if err != nil {
				return fmt.Errorf("bad bootstrap peer: %s", err)
			}

			bootCfg := bootstrap.BootstrapConfigWithPeers(addrs)
			bootCfg.MinPeerThreshold = cfg.Bootstrap.MinimumPeers

			bootstrapper, err := bootstrap.Bootstrap(peerID, p2pHost, nil, bootCfg)
			if err != nil {
				return fmt.Errorf("bootstrap failed: %s", err)
			}
			defer bootstrapper.Close()
		}

		peeringService, err = reloadPeering(cfg.Peering, nil, p2pHost)
		if err != nil {
			return fmt.Errorf("error loading peering service: %s", err)
		}

		log.Infow("libp2p servers initialized", "host_id", p2pHost.ID(), "multiaddr", p2pmaddr)
	}

	// Create ingest HTTP server
	var ingestSvr *httpingest.Server
	ingestAddr := cfg.Addresses.Ingest
	if cctx.String("listen-ingest") != "" {
		ingestAddr = cctx.String("listen-ingest")
	}
	if ingestAddr != "" && ingestAddr != "none" {
		ingestNetAddr, err := mautil.MultiaddrStringToNetAddr(ingestAddr)
		if err != nil {
			return fmt.Errorf("bad ingest address %s: %s", ingestAddr, err)
		}
		ingestSvr, err = httpingest.New(ingestNetAddr.String(), indexerCore, ingester, reg,
			httpingest.WithVersion(cctx.App.Version))
		if err != nil {
			return err
		}
	}

	// Create CAR mirror HTTP server
	var carMirrorSvr *carmirror.Server
	carMirrorAddr := cfg.Addresses.CarMirror
	if cctx.String("listen-car-mirror") != "" {
		carMirrorAddr = cctx.String("listen-car-mirror")
	}
	if carMirrorAddr != "" && carMirrorAddr != "none" {
		carMirrorNetAddr, err := mautil.MultiaddrStringToNetAddr(carMirrorAddr)
		if err != nil {
			return fmt.Errorf("bad car mirror address %s: %s", carMirrorAddr, err)
		}
		if ingester == nil {
			log.Warnw(
				"ingester is not initialized, cannot create car mirror server",
				"car_mirror_address", carMirrorAddr,
			)
		} else if ingester.GetExposableFilestore() == nil {
			log.Warnw(
				"ingester does not have a readable main advertisement mirror configured, cannot create car mirror server, "+
					"to enable, configure AdvertisementMirror.Main with MainMode read or readwrite",
				"car_mirror_address", carMirrorAddr,
			)
		} else {
			carMirrorSvr, err = carmirror.New(carMirrorNetAddr.String(), ingester.GetExposableFilestore())
			if err != nil {
				return err
			}
		}
	}

	// Create the import sender, which serves the datastore to an indexer
	// that imports it
	var importSvr *importhttp.Server
	if cfg.Import.Enabled() {
		if importSvr, err = newImportSender(cfg.Import, dstore); err != nil {
			return err
		}
	}

	reloadErrsChan := make(chan chan error, 1)

	// Create admin HTTP server
	var adminSvr *httpadmin.Server
	adminAddr := cfg.Addresses.Admin
	if cctx.String("listen-admin") != "" {
		adminAddr = cctx.String("listen-admin")
	}
	if adminAddr != "" && adminAddr != "none" {
		adminNetAddr, err := mautil.MultiaddrStringToNetAddr(adminAddr)
		if err != nil {
			return fmt.Errorf("bad admin address %s: %s", adminAddr, err)
		}
		adminSvr, err = httpadmin.New(adminNetAddr.String(), peerID, indexerCore, ingester, reg, reloadErrsChan)
		if err != nil {
			return err
		}
	}

	svrErrChan := make(chan error, 5)

	log.Info("Starting http servers")
	if findSvr != nil {
		go func() {
			svrErrChan <- findSvr.Start()
		}()
		fmt.Println("Find server:\t", cfg.Addresses.Finder)
	} else {
		fmt.Println("Find server:\t disabled")
	}
	if ingestSvr != nil {
		go func() {
			svrErrChan <- ingestSvr.Start()
		}()
		fmt.Println("Ingest server:\t", cfg.Addresses.Ingest)
	} else {
		fmt.Println("Ingest server:\t disabled")
	}
	if adminSvr != nil {
		go func() {
			svrErrChan <- adminSvr.Start()
		}()
		fmt.Println("Admin server:\t", cfg.Addresses.Admin)
	} else {
		fmt.Println("Admin server:\t disabled")
	}
	if carMirrorSvr != nil {
		go func() {
			svrErrChan <- carMirrorSvr.Start()
		}()
		fmt.Println("CAR mirror server:\t", cfg.Addresses.CarMirror)
	} else {
		fmt.Println("CAR mirror server:\t disabled")
	}
	if importSvr != nil {
		go func() {
			svrErrChan <- importSvr.Serve()
		}()
		fmt.Println("Import sender:\t", cfg.Import.ListenAddr)
	} else {
		fmt.Println("Import sender:\t disabled")
	}

	reloadSig := make(chan os.Signal, 1)
	signal.Notify(reloadSig, syscall.SIGHUP)

	// Output message to user (not to log).
	if cfg.Discovery.UseAssigner {
		fmt.Println("Indexer configured to use assigner service")
	}
	if reg.Frozen() {
		fmt.Println("Indexer is frozen")
	}
	fmt.Println("Indexer is ready")

	var cfgPath string
	if cctx.Bool("watch-config") {
		cfgPath, err = config.Path("", "")
		if err != nil {
			log.Errorw("Cannot get config file name", "err", err)
		}
	}

	var finalErr, statErr error
	var modTime time.Time
	var ticker *time.Ticker
	var timeChan <-chan time.Time

	if cfgPath != "" {
		modTime, _, statErr = fsutil.FileChanged(cfgPath, modTime)
		if statErr != nil {
			log.Error(err)
		}
		ticker = time.NewTicker(time.Duration(cfg.Indexer.ConfigCheckInterval))
		timeChan = ticker.C
	}

	shutdownTimeout := cfg.Indexer.ShutdownTimeout

	for endDaemon := false; !endDaemon; {
		select {
		case <-cctx.Done():
			// Command was canceled (ctrl-c)
			endDaemon = true
		case err = <-svrErrChan:
			log.Errorw("Failed to start server", "err", err)
			finalErr = ErrDaemonStart
			endDaemon = true
		case <-reloadSig:
			reloadErrsChan <- nil
		case errChan := <-reloadErrsChan:
			// A reload has been triggered by putting either an error channel
			// or nil on reloadErrsChan. If the reload signaler wants to know
			// if an error occurred, the the error channel is not nil.
			prevCfgChk := cfg.Indexer.ConfigCheckInterval
			if prevCfgChk != cfg.Indexer.ConfigCheckInterval {
				ticker.Reset(time.Duration(cfg.Indexer.ConfigCheckInterval))
			}

			cfg, err = reloadConfig(cfgPath, ingester, reg)
			if err != nil {
				log.Errorw("Error reloading conifg", "err", err)
				if errChan != nil {
					errChan <- errors.New("could not reload configuration")
				}
				continue
			}
			shutdownTimeout = cfg.Indexer.ShutdownTimeout

			if p2pHost != nil {
				peeringService, err = reloadPeering(cfg.Peering, peeringService, p2pHost)
				if err != nil {
					log.Errorw("Error reloading peering service", "err", err)
					if errChan != nil {
						errChan <- errors.New("could not reload peering service")
						continue
					}
				}
			}

			if errChan != nil {
				errChan <- nil
			}
		case <-timeChan:
			var changed bool
			modTime, changed, err = fsutil.FileChanged(cfgPath, modTime)
			if err != nil {
				if statErr == nil {
					log.Errorw("Cannot stat config file", "err", err, "path", cfgPath)
					statErr = err
				}
				continue
			}
			statErr = nil
			if changed {
				reloadErrsChan <- nil
			}
		}
	}
	if ticker != nil {
		ticker.Stop()
	}

	log.Infow("Shutting down daemon")

	// If a shutdown timeout is configured, then wait that amount of time for a
	// gradeful shutdown to before exiting with error.
	if shutdownTimeout > 0 {
		shCtx, shCancel := context.WithTimeout(context.Background(), time.Duration(shutdownTimeout))
		defer shCancel()

		go func() {
			// Wait for context to be canceled. Exit with error if timeout.
			<-shCtx.Done()
			if shCtx.Err() == context.DeadlineExceeded {
				fmt.Println("Timed out on shutdown, terminating...")
				os.Exit(-1)
			}
		}()
	}

	if carMirrorSvr != nil {
		if err = carMirrorSvr.Close(); err != nil {
			log.Errorw("Error shutting down car mirror server", "err", err)
			finalErr = ErrDaemonStop
		}
	}

	if importSvr != nil {
		if err = importSvr.Close(); err != nil {
			log.Errorw("Error shutting down import sender", "err", err)
			finalErr = ErrDaemonStop
		}
	}

	if peeringService != nil {
		peeringService.Stop()
	}

	if ingestSvr != nil {
		if err = ingestSvr.Close(); err != nil {
			log.Errorw("Error shutting down ingest server", "err", err)
			finalErr = ErrDaemonStop
		}
	}
	if findSvr != nil {
		if err = findSvr.Close(); err != nil {
			log.Errorw("Error shutting down find server", "err", err)
			finalErr = ErrDaemonStop
		}
	}
	if adminSvr != nil {
		if err = adminSvr.Close(); err != nil {
			log.Errorw("Error shutting down admin server", "err", err)
			finalErr = ErrDaemonStop
		}
	}

	// If ingester set, close ingester
	if ingester != nil {
		if err = ingester.Close(); err != nil {
			log.Errorw("Error closing ingester", "err", err)
			finalErr = ErrDaemonStop
		}
	}

	if valueStore != nil {
		if err = valueStore.Close(); err != nil {
			log.Errorw("Error closing value store", "err", err)
			finalErr = ErrDaemonStop
		}
	}

	log.Info("Indexer stopped")
	return finalErr
}

// pebbleOptions returns the options that the daemon opens its pebble value
// store with, from cfgIndexer
func pebbleOptions(cfgIndexer config.Indexer) *pbl.Options {
	// TODO: parameterize values and study what settings are right for sti

	// Default options copied from cockroachdb with the addition of 1GiB cache.
	// See:
	// - https://github.com/cockroachdb/cockroach/blob/14d19acfdfbc8eb5074ddb38f29ed92c40fac35b/pkg/storage/pebble.go#L701
	pebbleOpts := &pbl.Options{
		BytesPerSync:                10 << 20, // 10 MiB
		DisableWAL:                  cfgIndexer.PebbleDisableWAL,
		L0CompactionThreshold:       2,
		L0StopWritesThreshold:       1000,
		LBaseMaxBytes:               64 << 20, // 64 MiB
		CompactionConcurrencyRange:  func() (int, int) { return 1, 10 },
		MemTableSize:                64 << 20, // 64 MiB
		MemTableStopWritesThreshold: 4,
		WALBytesPerSync:             10 << 20, // 10 MiB
		WALMinSyncInterval:          func() time.Duration { return 30 * time.Second },
	}
	switch cfgIndexer.PebbleFormatMajorVersion {
	case 0: // Use current format.
	case -1:
		// Pebble DB format configured to use latest. Automatically ratchet
		// the database to the latest format. This may prevent downgrade.
		pebbleOpts.FormatMajorVersion = pbl.FormatNewest
	default:
		// Use configured format.
		pebbleOpts.FormatMajorVersion = pbl.FormatMajorVersion(cfgIndexer.PebbleFormatMajorVersion)
		if pebbleOpts.FormatMajorVersion < pbl.FormatNewest {
			// Pebble DB format is configured, but is not the latest.
			log.Warnf("A newer pebble db format is available.\n"+
				"  To upgrade, set the following in the Indexer config:\n"+
				"    \"PebbleFormatMajorVersion\": %d", int(pbl.FormatNewest))
		}
	}

	pebbleOpts.Experimental.ReadCompactionRate = 10 << 20 // 20 MiB

	for i := range pebbleOpts.Levels {
		pebbleOpts.Levels[i].BlockSize = 32 << 10       // 32 KiB
		pebbleOpts.Levels[i].IndexBlockSize = 256 << 10 // 256 KiB
		pebbleOpts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
		pebbleOpts.Levels[i].FilterType = pbl.TableFilter
	}
	pebbleOpts.Levels[len(pebbleOpts.Levels)-1].FilterPolicy = nil
	pebbleOpts.Cache = pbl.NewCache(int64(cfgIndexer.PebbleBlockCacheSize))
	pebbleOpts.EnsureDefaults()
	return pebbleOpts
}

// defaultPebbleOptions returns the options that the daemon opens its pebble
// value store with when its Indexer config has the defaults
func defaultPebbleOptions() *pbl.Options {
	return pebbleOptions(config.NewIndexer())
}

func createValueStore(ctx context.Context, cfgIndexer config.Indexer) (indexer.Interface, int, string, error) {
	var dir string
	var err error
	var vs indexer.Interface
	var minKeyLen int

	switch cfgIndexer.ValueStoreType {
	case vstoreDHStore:
		vs, err = dhstore.New(cfgIndexer.DHStoreURL,
			dhstore.WithDHBatchSize(cfgIndexer.DHBatchSize),
			dhstore.WithDHStoreCluster(cfgIndexer.DHStoreClusterURLs),
			dhstore.WithHttpClientTimeout(time.Duration(cfgIndexer.DHStoreHttpClientTimeout)))
	case vstoreMemory:
		vs, err = memory.New(), nil
	case vstorePebble:
		dir, err = config.Path("", cfgIndexer.ValueStoreDir)
		if err != nil {
			return nil, 0, "", err
		}
		log.Infow("Valuestore initializing/opening", "type", cfgIndexer.ValueStoreType, "path", dir)

		if err = fsutil.DirWritable(dir); err != nil {
			return nil, 0, "", err
		}

		pebbleOpts := pebbleOptions(cfgIndexer)

		var storeOpts []pebble.Option
		if cfgIndexer.Metering != nil && cfgIndexer.Metering.Enabled {
			storeOpts = append(storeOpts, pebble.WithMetering(pebble.MeteringConfig{
				BatchSize:             cfgIndexer.Metering.ScanBatchSize,
				Interval:              time.Duration(cfgIndexer.Metering.ScanInterval),
				TimeFill:              cfgIndexer.Metering.TimeFill,
				ExportProviderMetrics: cfgIndexer.Metering.ExportProviderMetrics,
				Cleanup:               cfgIndexer.Metering.Cleanup,
			}))
		}
		vs, err = pebble.New(dir, pebbleOpts, storeOpts...)
	case vstoreRelayx:
		if cfgIndexer.RelayX != nil {
			vs, err = relayx.NewClient(relayx.WithServerAddr(cfgIndexer.RelayX.ServerAddr))
		} else {
			vs, err = relayx.NewClient()
		}
	default:
		err = fmt.Errorf("unrecognized store type: %s", cfgIndexer.ValueStoreType)
	}
	if err != nil {
		return nil, 0, "", fmt.Errorf("cannot create %s value store: %w", cfgIndexer.ValueStoreType, err)
	}
	return vs, minKeyLen, dir, nil
}

// migrateLoggers are the loggers of the import's own logs
var migrateLoggers = []string{"indexer", "indexer/migrate"}

// setMigrateLogLevels sets the log levels of --log-level and
// --log-level-other. A GOLOG_LOG_LEVEL in the environment is kept unless
// either flag is given.
func setMigrateLogLevels(cctx *cli.Context) error {
	if os.Getenv("GOLOG_LOG_LEVEL") != "" && !cctx.IsSet("log-level") && !cctx.IsSet("log-level-other") {
		return nil
	}
	if err := logging.SetLogLevel("*", cctx.String("log-level-other")); err != nil {
		return fmt.Errorf("bad --log-level-other: %w", err)
	}
	for _, name := range migrateLoggers {
		if err := logging.SetLogLevel(name, cctx.String("log-level")); err != nil {
			return fmt.Errorf("bad --log-level: %w", err)
		}
	}
	return nil
}

func setLoggingConfig(cfgLogging config.Logging) error {
	// Set overall log level.
	err := logging.SetLogLevel("*", cfgLogging.Level)
	if err != nil {
		return err
	}

	// Set level for individual loggers.
	for loggerName, level := range cfgLogging.Loggers {
		err = logging.SetLogLevel(loggerName, level)
		if err != nil {
			if errors.Is(err, logging.ErrNoSuchLogger) {
				log.Warnf("Ignoring configuration for nonexistent logger: %s", loggerName)
				continue
			}
			return fmt.Errorf("failed to set log level %q for logger %q: %s", level, loggerName, err)
		}
	}
	return nil
}

func loadConfig(filePath string) (*config.Config, error) {
	cfg, err := config.Load(filePath)
	if err != nil {
		return nil, fmt.Errorf("cannot load config file: %w", err)
	}
	if cfg.Version != config.Version {
		log.Warn("Configuration file out-of-date. Upgrade by running: storetheindex init --upgrade")
	}

	if cfg.Datastore.Type != "levelds" {
		return nil, fmt.Errorf("only levelds datastore type supported, %q not supported", cfg.Datastore.Type)
	}

	return cfg, nil
}

func reloadConfig(cfgPath string, ingester *ingest.Ingester, reg *registry.Registry) (*config.Config, error) {
	cfg, err := loadConfig(cfgPath)
	if err != nil {
		return nil, err
	}

	err = reg.SetPolicy(cfg.Discovery.Policy)
	if err != nil {
		return nil, fmt.Errorf("failed to set policy config: %w", err)
	}

	if ingester != nil {
		ingester.RunWorkers(cfg.Ingest.IngestWorkerCount)
		ingester.Skip500EntriesError(cfg.Ingest.Skip500EntriesError)
	}

	err = setLoggingConfig(cfg.Logging)
	if err != nil {
		return nil, fmt.Errorf("failed to configure logging: %w", err)
	}

	log.Info("Reloaded reloadable values from configuration")
	return cfg, nil
}

func reloadPeering(cfg config.Peering, peeringService *peering.PeeringService, p2pHost host.Host) (*peering.PeeringService, error) {
	// If no peers are configured, then stop peering service if it is running.
	if len(cfg.Peers) == 0 {
		if peeringService != nil {
			peeringService.Stop()
		}
		return nil, nil
	}

	curPeers, err := cfg.PeerAddrs()
	if err != nil {
		return nil, fmt.Errorf("bad peering peer: %s", err)
	}

	// If peering service is not running, add peers and start service.
	if peeringService == nil {
		peeringService = peering.NewPeeringService(p2pHost)
		for i := range curPeers {
			peeringService.AddPeer(curPeers[i])
		}
		err = peeringService.Start()
		if err != nil {
			return nil, fmt.Errorf("failed to start peering service: %w", err)
		}
		return peeringService, nil
	}

	// Peering service is running, so remove peers that are no longer listed.
	prevPeers := peeringService.ListPeers()

	for _, prev := range prevPeers {
		found := false
		for _, cur := range curPeers {
			if cur.ID == prev.ID {
				found = true
				break
			}
		}
		if !found {
			peeringService.RemovePeer(prev.ID)
		}
	}

	for i := range curPeers {
		peeringService.AddPeer(curPeers[i])
	}

	return peeringService, nil
}

// newImportSender returns the import sender of cfg for dstore, which must
// be a LevelDB datastore. cfg.ListenAddr is a multiaddr or a "host:port".
func newImportSender(cfg config.Import, dstore datastore.Batching) (*importhttp.Server, error) {
	listen := cfg.ListenAddr
	if strings.HasPrefix(listen, "/") {
		netAddr, err := mautil.MultiaddrStringToNetAddr(listen)
		if err != nil {
			return nil, fmt.Errorf("bad import listen address %s: %w", listen, err)
		}
		listen = netAddr.String()
	}
	token, err := cfg.ReadToken()
	if err != nil {
		return nil, err
	}
	ds, ok := dstore.(*leveldb.Datastore)
	if !ok {
		return nil, fmt.Errorf("the import sender needs a LevelDB datastore, not %T", dstore)
	}
	return importsender.New(listen, ds, token, cfg.PartBytes, cfg.MaxKeyBytes)
}

// checkMigration refuses an indexer whose datastore holds an import that
// started and is not done, unless force is set
func checkMigration(ctx context.Context, cfg config.Datastore, force bool) error {
	ds, _, err := createDatastore(ctx, cfg.Dir, cfg.Type, false)
	if err != nil {
		return err
	}
	defer func() { _ = ds.Close() }()
	err = migrate.CheckFinished(ctx, ds)
	if err != nil && force {
		log.Warnw("Starting on an import that is not done, or whose state cannot be read; its data may be incomplete", "err", err)
		return nil
	}
	return err
}
