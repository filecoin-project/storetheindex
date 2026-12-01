package ingest

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gammazero/chanqueue"
	"github.com/ipfs/go-cid"
	"github.com/ipfs/go-datastore"
	"github.com/ipfs/go-datastore/query"
	logging "github.com/ipfs/go-log/v2"
	"github.com/ipld/go-ipld-prime"
	cidlink "github.com/ipld/go-ipld-prime/linking/cid"
	indexer "github.com/ipni/go-indexer-core"
	"github.com/ipni/go-libipni/announce"
	"github.com/ipni/go-libipni/dagsync"
	"github.com/ipni/storetheindex/config"
	"github.com/ipni/storetheindex/filestore"
	"github.com/ipni/storetheindex/internal/metrics"
	"github.com/ipni/storetheindex/internal/registry"
	"github.com/ipni/storetheindex/rate"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"go.opencensus.io/stats"
	"go.opencensus.io/tag"
	"go.uber.org/zap"
)

var log = logging.Logger("indexer/ingest")

// errProviderBusy is returned by a provider claim that waited
// providerBusyWait while another chain was ingesting the provider.
var errProviderBusy = errors.New("provider is busy ingesting another chain")

// prefix used to track latest sync in datastore.
const (
	// syncPrefix identifies the latest sync for each provider.
	syncPrefix = "/sync/"
	// adProcessedPrefix identifies all processed advertisements.
	adProcessedPrefix = "/adProcessed/"
	// adProcessedFrozenPrefix identifies all advertisements processed while in
	// frozen mode. Used for unfreezing.
	adProcessedFrozenPrefix = "/adF/"
	// adSkipReasonPrefix identifies the skip reason for permanently skipped ads.
	adSkipReasonPrefix = "/adSkipReason/"
	// Marker byte values for /adProcessed/<cid>.
	// Explicit values; these are a persisted on-disk format.
	//
	// The stored value is the marker byte, optionally followed by 8
	// bytes holding little-endian microseconds since the Unix epoch
	// recording when the marker was last written. Legacy records are
	// marker-only (1 byte); current writes of processed and skipped
	// markers are 9 bytes. Readers accept trailing bytes after the
	// timestamp.
	adMarkerUnprocessed byte = 0 // unprocessed
	adMarkerProcessed   byte = 1 // processed successfully
	adMarkerResync      byte = 2 // marked for resync
	adMarkerSkipped     byte = 3 // processed but permanently skipped
	// adProcessedMarkerTimeLen is the size of the optional unix-microseconds
	// suffix stored after the marker byte.
	adProcessedMarkerTimeLen = 8
	// metricsUpdateInterval determines how ofter to update ingestion metrics.
	metricsUpdateInterval = time.Minute
	// adsScannedLogInterval is how often to log ad-chain scanning progress.
	adsScannedLogInterval = 10000
	// providerBusyWait is how long a chain waits to claim a provider that
	// another chain is ingesting. A chain that gives up is retried by the
	// publisher's next announce or by the poller.
	providerBusyWait = time.Minute
)

type adProcessedEvent struct {
	publisher peer.ID
	// Head of the chain being processed.
	headAdCid cid.Cid
	// Actual adCid being processing.
	adCid cid.Cid
	// A non-nil value indicates failure to process the ad for adCid.
	err error
}

type adInfo struct {
	cid      cid.Cid
	provider peer.ID
	resync   bool
	skip     bool
}

// Ingester is a type that uses dagsync for the ingestion protocol.
//
// ## Advertisement Ingestion Constraints
//
// 1. If an Ad is processed, all older ads referenced by this ad (towards the
// start of the ad chain), have also been processes. For example, given some
// chain A <- B <- C, the indexer will never be in the state that it indexed A
// & C but not B.
//
// 2. An indexer will index an Ad chain, but will not make any guarantees about
// consistency in the presence of multiple ad chains for a given provider. For
// example if a provider publishes two ad chains at the same time chain1 and
// chain2 the indexer will apply whichever chain it learns about first, then
// apply the other chain.
//
// 3. An indexer will not index the same Ad twice. An indexer will be resilient
// to restarts. If the indexer goes down and comes back up it should not break
// constraint 1.
type Ingester struct {
	host    host.Host
	ds      datastore.Batching
	dsTmp   datastore.Batching
	lsys    ipld.LinkSystem
	indexer indexer.Interface

	closeOnce sync.Once

	sub         *dagsync.Subscriber
	syncTimeout time.Duration

	reg *registry.Registry

	// syncStatus tracks live sync progress per publisher (one main provider at
	// a time; extended providers are not tracked).
	syncStatus   map[peer.ID]*syncTracker
	syncStatusMu sync.Mutex

	// inEvents is used to send an adProcessedEvent to the distributeEvents
	// goroutine, when an advertisement in marked complete or having an error.
	inEvents chan adProcessedEvent

	// outEventsChans is a slice of channels, where each channel delivers a
	// copy of an adProcessedEvent to an onAdProcessed reader.
	outEventsChans map[peer.ID][]chan<- adProcessedEvent
	outEventsMutex sync.Mutex

	autoSyncDone      chan struct{}
	closePendingSyncs chan struct{}

	overwriteMirrorOnResync bool

	// A map of providers currently being processed. Used to detect if multiple
	// publishers are supplying ads for the same provide at the same time. The
	// channel of a provider is closed when the provider is released.
	providersBusy   map[peer.ID]chan struct{}
	providersBusyMu sync.Mutex
	// providerBusyWait is how long a chain waits to claim a busy provider.
	providerBusyWait time.Duration

	// Used to stop watching for sync finished events from dagsync.
	cancelOnSyncFinished context.CancelFunc

	// Channels that workers read from.
	syncFinishedEvents <-chan dagsync.SyncFinished
	syncInProgressMu   sync.Mutex
	syncInProgress     map[peer.ID]*dagsync.SyncFinished

	// Context and cancel function used to cancel all workers.
	cancelWorkers context.CancelFunc
	workersCtx    context.Context

	// Worker pool resizing.
	nextWorkerNum  int
	stopWorker     chan struct{}
	waitForWorkers sync.WaitGroup
	workerPoolSize int

	// Multihash minimum length
	minKeyLen int

	// entriesDepthLimit is the deepest HAMT node, below the root, that is
	// synced, and the number of nodes below the root of a HAMT after which
	// the sync stops. A value less than 1 sets no limit.
	entriesDepthLimit int

	mirror        adMirror
	mhsFromMirror atomic.Uint64

	// Ingest rates
	ingestRates *rate.Map

	skip500EntsErr atomic.Bool

	// metrics
	totalNonRmAds atomic.Int64
	totalRmAds    atomic.Int64
	workersActive atomic.Int32
}

// NewIngester creates a new Ingester that uses a dagsync Subscriber to handle
// communication with providers.
func NewIngester(cfg config.Ingest, h host.Host, idxr indexer.Interface, reg *registry.Registry, ds, dsTmp datastore.Batching) (*Ingester, error) {
	if cfg.IngestWorkerCount == 0 {
		return nil, errors.New("ingester worker count must be > 0")
	}

	ing := &Ingester{
		host:        h,
		ds:          ds,
		dsTmp:       dsTmp,
		lsys:        mkLinkSystem(dsTmp, reg),
		indexer:     idxr,
		syncTimeout: time.Duration(cfg.SyncTimeout),
		reg:         reg,
		syncStatus:  make(map[peer.ID]*syncTracker),
		inEvents:    make(chan adProcessedEvent, 1),

		autoSyncDone:      make(chan struct{}),
		closePendingSyncs: make(chan struct{}),

		overwriteMirrorOnResync: cfg.OverwriteMirrorOnResync,
		providersBusy:           make(map[peer.ID]chan struct{}),
		providerBusyWait:        providerBusyWait,
		stopWorker:              make(chan struct{}),

		syncInProgress: make(map[peer.ID]*dagsync.SyncFinished),

		minKeyLen: cfg.MinimumKeyLength,

		entriesDepthLimit: cfg.EntriesDepthLimit,

		ingestRates: rate.NewMap(),
	}

	ing.workersCtx, ing.cancelWorkers = context.WithCancel(context.Background())

	var err error
	ing.mirror, err = newMirror(ing.workersCtx, cfg.AdvertisementMirror, ing.dsTmp)
	if err != nil {
		return nil, err
	}

	ing.skip500EntsErr.Store(cfg.Skip500EntriesError)

	// Create and start subscriber. This also registers the storage hook to
	// index data as it is received.
	sub, err := dagsync.NewSubscriber(h, ing.lsys,
		dagsync.AdsDepthLimit(int64(cfg.AdvertisementDepthLimit)),
		dagsync.EntriesDepthLimit(int64(cfg.EntriesDepthLimit)),
		dagsync.FirstSyncDepth(int64(cfg.FirstSyncDepth)),
		dagsync.WithLastKnownSync(ing.getLastKnownSync),
		dagsync.SegmentDepthLimit(int64(cfg.SyncSegmentDepthLimit)),
		dagsync.BlockHook(ing.generalDagsyncBlockHook),
		dagsync.BlockSyncAfterDone(),
		dagsync.RecvAnnounce(cfg.PubSubTopic,
			announce.WithAllowPeer(reg.Allowed),
			announce.WithFilterIPs(reg.FilterIPsEnabled()),
			announce.WithResend(cfg.ResendDirectAnnounce),
		),
		dagsync.MaxAsyncConcurrency(cfg.MaxAsyncConcurrency),
		dagsync.HttpTimeout(time.Duration(cfg.HttpSyncTimeout)),
		dagsync.RetryableHTTPClient(cfg.HttpSyncRetryMax, time.Duration(cfg.HttpSyncRetryWaitMin), time.Duration(cfg.HttpSyncRetryWaitMax)),
	)
	if err != nil {
		log.Errorw("Failed to start dagsync subscriber", "err", err)
		return nil, errors.New("ingester subscriber failed")
	}
	ing.sub = sub

	ing.syncFinishedEvents, ing.cancelOnSyncFinished = ing.sub.OnSyncFinished()

	ing.RunWorkers(cfg.IngestWorkerCount)

	// Start distributor to send SyncFinished messages to interested parties.
	go ing.distributeEvents()

	go ing.metricsUpdater()

	go ing.autoSync()

	return ing, nil
}

func (ing *Ingester) GetAllIngestRates() map[string]rate.Rate {
	return ing.ingestRates.GetAll()
}

func (ing *Ingester) GetIngestRate(peerID peer.ID) (rate.Rate, bool) {
	return ing.ingestRates.Get(string(peerID))
}

func (ing *Ingester) MultihashesFromMirror() uint64 {
	return ing.mhsFromMirror.Load()
}

func (ing *Ingester) Skip500EntriesError(skip bool) {
	ing.skip500EntsErr.Store(skip)
}

func (ing *Ingester) generalDagsyncBlockHook(publisher peer.ID, c cid.Cid, actions dagsync.SegmentSyncActions) {
	// If this ad is already fully processed, all older ads are too.
	// Stop advancing without loading the ad data.
	adState, err := ing.adAlreadyProcessed(context.Background(), c)
	if err != nil {
		ing.EndScan(publisher, err)
		actions.FailSync(err)
		return
	}
	if adState.Processed {
		log.Debugw("Reached already processed advertisement; stopping scan", "publisher", publisher, "adCid", c)
		actions.SetNextSyncCid(cid.Undef)
		return
	}

	if !adState.Known {
		if err := ing.markAdUnprocessed(c, false); err != nil {
			log.Errorw("Failed to mark advertisement as unprocessed in block hook", "cid", c, "err", err)
		}
	}

	// The only kind of block we should get by loading CIDs here should be
	// Advertisement.
	//
	// Because:
	//  - the default subscription selector only selects advertisements.
	//  - explicit Ingester.Sync only selects advertisement.
	//  - entries are synced with an explicit selector separate from
	//    advertisement syncs and should use dagsync.ScopedBlockHook to
	//    override this hook and decode chunks instead.
	//
	// Therefore, we only attempt to load advertisements here and signal
	// failure if the load fails.
	ad, err := ing.loadAd(c)
	if err != nil {
		ing.EndScan(publisher, err)
		actions.FailSync(err)
		return
	}

	providerID, _ := peer.Decode(ad.Provider)
	adsScanned := ing.RecordAdScanned(publisher, providerID, c)
	if adsScanned%adsScannedLogInterval == 0 {
		log.Infow("Scanning advertisement chain", "publisher", publisher, "adsScanned", adsScanned, "adCid", c)
	}

	if ad.PreviousID != nil {
		actions.SetNextSyncCid(ad.PreviousID.(cidlink.Link).Cid)
	} else {
		actions.SetNextSyncCid(cid.Undef)
	}
}

// Close stops the ingester and all its workers.
func (ing *Ingester) Close() error {
	ing.cancelOnSyncFinished()

	// Tell workers to stop ingestion in progress.
	ing.cancelWorkers()

	// Close dagsync transport.
	err := ing.sub.Close()
	log.Info("dagsync subscriber stopped")

	// Dismiss any event readers.
	ing.outEventsMutex.Lock()
	for _, chans := range ing.outEventsChans {
		for _, ch := range chans {
			close(ch)
		}
	}
	ing.outEventsChans = nil
	ing.outEventsMutex.Unlock()

	ing.closeOnce.Do(func() {
		<-ing.autoSyncDone
		ing.waitForWorkers.Wait()
		log.Info("Workers stopped")
		close(ing.closePendingSyncs)
		log.Info("Pending sync processing stopped")

		// Stop the distribution goroutine.
		close(ing.inEvents)

		log.Info("Ingester stopped")
	})

	return err
}

func Unfreeze(unfrozen map[peer.ID]cid.Cid, dstore datastore.Datastore) error {
	// Unfreeze is not cancelable since unfrozen data can only be acquired once
	// from the registry.
	ctx := context.Background()

	// Remove all ads processed while frozen.
	err := removeProcessedFrozen(ctx, dstore)
	if err != nil {
		return fmt.Errorf("cannot remove processed ads: %w", err)
	}

	for pubID, frozenAt := range unfrozen {
		// If there was no previous frozen ad, then there was no latest ad
		// when the indexer was frozen.
		if frozenAt == cid.Undef {
			err = dstore.Delete(ctx, datastore.NewKey(syncPrefix+pubID.String()))
			if err != nil {
				log.Errorw("Unfreeze cannot delete last processed ad", "err", err)
			}
			continue
		}

		// Set last processed ad to previous frozen at ad.
		err = dstore.Put(ctx, datastore.NewKey(syncPrefix+pubID.String()), frozenAt.Bytes())
		if err != nil {
			log.Errorw("Unfreeze cannot set advertisement as last processed", "err", err)
		}
	}
	return nil
}

func removeProcessedFrozen(ctx context.Context, dstore datastore.Datastore) error {
	q := query.Query{
		Prefix:   adProcessedFrozenPrefix,
		KeysOnly: true,
	}
	results, err := dstore.Query(ctx, q)
	if err != nil {
		return err
	}

	ents, err := results.Rest()
	if err != nil {
		return err
	}

	for i := range ents {
		key := ents[i].Key
		err = dstore.Delete(ctx, datastore.NewKey(key))
		if err != nil {
			return err
		}
		err = dstore.Delete(ctx, datastore.NewKey(adProcessedPrefix+path.Base(key)))
		if err != nil {
			return err
		}
	}

	return nil
}

// Sync syncs advertisements, up to the latest advertisement, from a publisher.
// Sync returns the final CID that was synced by the call to Sync.
//
// Sync works by first fetching each advertisement from the specified peer
// starting at the most recent and traversing to the advertisement last seen by
// the indexer, or until the advertisement depth limit is reached. Then the
// entries in each advertisement are synced and the multihashes in each entry
// are indexed.
//
// The depth argument specifies the recursion depth limit to use during sync.
// Its value may less than -1 for no limit, 0 to use the indexer's configured
// value, or greater than 1 for an explicit limit.
//
// The resync argument specifies whether to stop the traversal at the latest
// known advertisement that is already synced. If set to true, the traversal
// will continue until either there are no more advertisements left or the
// recursion depth limit is reached.
//
// The stopAdCid argument, if not cid.Undef, specifies that the sync should
// only include advertisements that are more recent than the ad identified by
// stopAdCid.
//
// The reference to the latest synced advertisement returned by GetLatestSync
// is only updated if the given depth is zero and resync is set to false.
//
// The Context argument controls the lifetime of the sync. Canceling it cancels
// the sync and causes the multihash channel to close without any data.
func (ing *Ingester) Sync(ctx context.Context, peerInfo peer.AddrInfo, depth int, resync bool, stopAdCid cid.Cid) (cid.Cid, error) {
	err := peerInfo.ID.Validate()
	if err != nil {
		return cid.Undef, errors.New("invalid provider id")
	}

	log := log.With("peer", peerInfo.ID, "addrs", peerInfo.Addrs, "depth", depth, "resync", resync)
	log.Info("Explicitly syncing the latest advertisement")

	// Ad chain traversal stops at the latest known head, unless resyncing.
	var opts []dagsync.SyncOption
	var latest cid.Cid
	if resync {
		// If this is a resync, then it is necessary to mark the ad as
		// unprocessed so that everything can be reingested from the start of
		// this sync. Create a scoped block-hook to do this.
		opts = append(opts, dagsync.WithAdsResync(true),
			dagsync.ScopedBlockHook(func(i peer.ID, c cid.Cid, actions dagsync.SegmentSyncActions) {
				if err := ing.markAdUnprocessed(c, true); err != nil {
					log.Errorw("Failed to mark ad as unprocessed", "err", err, "adCid", c)
				}
				// Call the general hook because scoped block hook overrides the
				// subscriber's general block hook.
				ing.generalDagsyncBlockHook(i, c, actions)
			}))
	} else {
		// If explicitly syncing, then start from the last fully processed
		// advertisement and not the last seen advertisement.
		latest, err = ing.setSyncStop(peerInfo.ID)
		if err != nil {
			return cid.Undef, fmt.Errorf("failed to set sync stop node: %w", err)
		}
	}

	if depth != 0 {
		opts = append(opts, dagsync.ScopedDepthLimit(int64(depth)))
	}

	if stopAdCid != cid.Undef {
		opts = append(opts, dagsync.WithStopAdCid(stopAdCid))
	}

	syncDone, cancel := ing.onAdProcessed(peerInfo.ID)
	defer cancel()

	syncCtx := ctx
	if ing.syncTimeout != 0 {
		var syncCancel context.CancelFunc
		syncCtx, syncCancel = context.WithTimeout(ctx, ing.syncTimeout)
		defer syncCancel()
	}

	// Start syncing. Notifications for the finished sync are sent
	// asynchronously. Sync with cid.Undef so that the latest head is queried
	// by dagsync via head-publisher.
	c, err := ing.sub.SyncAdChain(syncCtx, peerInfo, opts...)
	if err != nil {
		ing.EndScan(peerInfo.ID, err)
		ing.reg.SetLastError(peerInfo.ID, err)
		return cid.Undef, fmt.Errorf("failed to sync: %w", err)
	}
	// Do not persist the latest sync here, because that is done after
	// processing the ad.

	// If the head is the ad where the sync stops, then dagsync fetches nothing
	// and sends no SyncFinished event, so do not wait for syncDone.
	if c == stopAdCid {
		log.Infow("Latest advertisement is where the sync stops", "adCid", c)
		return c, nil
	}

	// If latest head had already finished syncing, then do not wait for
	// syncDone since it will never happen.
	if !resync && latest == c {
		log.Infow("Latest advertisement already processed", "adCid", c)
		return c, nil
	}

	log.Debugw("Syncing advertisements up to latest", "adCid", c)
	for {
		select {
		case adProcessedEvent := <-syncDone:
			log.Debugw("Synced advertisement", "adCid", adProcessedEvent.adCid)
			if adProcessedEvent.err != nil {
				// If an error occurred then the adProcessedEvent.adCid will be
				// the cid that caused the error, and there will not be any
				// future adProcessedEvents. Therefore, check the headAdCid to
				// see if this was the sync that was started.
				if adProcessedEvent.headAdCid == c {
					return cid.Undef, adProcessedEvent.err
				}
			} else if adProcessedEvent.adCid == c {
				return c, nil
			}
		case <-ctx.Done():
			return cid.Undef, ctx.Err()
		case <-ing.closePendingSyncs:
			// When shutting down the ingester, calls to Sync may return "sync
			// closed" error, or this error may be returned first depending on
			// goroutine scheduling.
			return cid.Undef, errors.New("sync canceled: service closed")
		}
	}
}

// Announce sends an announce message to directly to dagsync, instead of
// through pubsub.
func (ing *Ingester) Announce(ctx context.Context, nextCid cid.Cid, pubAddrInfo peer.AddrInfo) error {
	log.Infow("Handling direct announce request", "peer", pubAddrInfo.ID, "cid", nextCid, "addrs", pubAddrInfo.Addrs)
	return ing.sub.Announce(ctx, nextCid, pubAddrInfo)
}

// markAdUnprocessed takes an advertisement CID and marks it as unprocessed.
// This lets the ad be re-ingested in case re-ingesting with different depths
// or processing even earlier ads and need to reprocess later ones so that the
// indexer re-ingests the later ones in the context of the earlier ads, and
// thus become consistent.
//
// During a sync, this should be called be in order from newest to oldest ad.
// This is so that if something fails to get marked as unprocessed, the
// constraint is maintained that if an ad is processed then all older ads are
// also processed.
//
// When forResync is true, index counts are not added to the existing index
// count.
func (ing *Ingester) markAdUnprocessed(adCid cid.Cid, forResync bool) error {
	data := []byte{adMarkerUnprocessed}
	if forResync {
		data = []byte{adMarkerResync}
	}
	return ing.ds.Put(context.Background(), datastore.NewKey(adProcessedPrefix+adCid.String()), data)
}

type adProcessedState struct {
	Known      bool
	Processed  bool
	Skipped    bool
	Resync     bool
	ModifiedAt uint64
}

func (ing *Ingester) adAlreadyProcessed(ctx context.Context, adCid cid.Cid) (adProcessedState, error) {
	v, err := ing.ds.Get(ctx, datastore.NewKey(adProcessedPrefix+adCid.String()))
	if errors.Is(err, datastore.ErrNotFound) {
		return adProcessedState{}, nil
	} else if err != nil {
		return adProcessedState{}, err
	}
	if len(v) == 0 {
		return adProcessedState{}, fmt.Errorf("empty value for ad processed marker %s", adCid)
	}

	state := adProcessedState{
		Known:     true,
		Processed: v[0] == adMarkerProcessed || v[0] == adMarkerSkipped,
		Skipped:   v[0] == adMarkerSkipped,
		Resync:    v[0] == adMarkerResync,
	}

	if len(v) >= 1+adProcessedMarkerTimeLen {
		state.ModifiedAt = binary.LittleEndian.Uint64(v[1:])
	}

	return state, nil
}

type AdState struct {
	Known       bool
	Processed   bool
	Skipped     bool
	SkipReason  string
	Resync      bool
	Frozen      bool
	IndexedTime *time.Time
	SkippedTime *time.Time
}

// Indexed reports whether the advertisement's content should be considered
// available from this indexer.
//
// An ad is indexed only when it was fully processed while the indexer was not
// frozen. Ads marked for resync are treated as not indexed because a resync
// invalidates the previous processing result until the ad is processed again.
// Ads that were permanently skipped (malformed, decode failure, etc.) are not
// indexed even though they are marked as processed in the marker layer.
func (s AdState) Indexed() bool {
	return s.Processed && !s.Skipped && !s.Resync && !s.Frozen
}

// GetAdState returns the known state for an advertisement.
//
// Processed is true when the ad is marked fully processed (/adProcessed/ value
// 1 or 3). Skipped is true when the ad was permanently skipped (value 3).
// SkipReason contains the reason for the skip. Resync is true when the ad is
// marked for resync (value 2). Frozen is true when the ad was processed while
// the indexer was in frozen mode (/adF/ key present); frozen processing updates
// provider metadata but does not index entry multihashes. Known is false when
// the ad has never been seen (datastore.ErrNotFound). IndexedTime is set only
// when Indexed() is true and the stored marker includes a modification
// timestamp. SkippedTime is set only when the ad is skipped and the stored
// marker includes a modification timestamp. Ads recorded before timestamps
// were stored have nil IndexedTime and SkippedTime.
func (ing *Ingester) GetAdState(ctx context.Context, adCid cid.Cid) (state AdState, err error) {
	adState, err := ing.adAlreadyProcessed(ctx, adCid)
	if err != nil {
		return state, err
	}
	state.Known = adState.Known
	state.Processed = adState.Processed
	state.Skipped = adState.Skipped
	state.Resync = adState.Resync

	if adState.Skipped {
		reason, err2 := ing.ds.Get(ctx, datastore.NewKey(adSkipReasonPrefix+adCid.String()))
		if err2 != nil && !errors.Is(err2, datastore.ErrNotFound) {
			return state, err2
		}
		state.SkipReason = string(reason)
	}

	_, err = ing.ds.Get(ctx, datastore.NewKey(adProcessedFrozenPrefix+adCid.String()))
	switch {
	case errors.Is(err, datastore.ErrNotFound):
		state.Frozen = false
	case err != nil:
		return state, err
	default:
		state.Frozen = true
	}

	// IndexedTime and SkippedTime are reported from the same stored
	// ModifiedAt value. Frozen must be loaded first so Indexed() is
	// accurate. Legacy 1-byte markers have ModifiedAt == 0.
	if adState.ModifiedAt != 0 {
		unixMicros := time.UnixMicro(int64(adState.ModifiedAt)).UTC()
		switch {
		case state.Indexed():
			state.IndexedTime = &unixMicros
		case state.Skipped:
			state.SkippedTime = &unixMicros
		}
	}

	return state, nil
}

// GetAdStates returns the known state for a batch of advertisements.
// Results are returned in the same order as the input slice. Duplicate CIDs
// are read once and answered per position. On error, returns nil and an
// error wrapping the failing CID; no partial results are returned.
func (ing *Ingester) GetAdStates(ctx context.Context, adCids []cid.Cid) ([]AdState, error) {
	results := make([]AdState, len(adCids))
	seen := make(map[cid.Cid]AdState, len(adCids))
	for i, adCid := range adCids {
		if st, ok := seen[adCid]; ok {
			results[i] = st
			continue
		}
		st, err := ing.GetAdState(ctx, adCid)
		if err != nil {
			return nil, fmt.Errorf("reading ad state for %s: %w", adCid, err)
		}
		seen[adCid] = st
		results[i] = st
	}
	return results, nil
}

// MarkAdProcessed explicitly marks an advertisement as processed. This is used
// to avoid ingesting this and previous advertisements.
func (ing *Ingester) MarkAdProcessed(publisher peer.ID, adCid cid.Cid) error {
	return ing.markAdProcessed(publisher, adCid, false, false)
}

func (ing *Ingester) markAdProcessed(publisher peer.ID, adCid cid.Cid, frozen, mirrored bool) error {
	return ing.writeAdMarker(publisher, adCid, adMarkerProcessed, frozen, mirrored)
}

// MarkAdSkipped explicitly marks an advertisement as permanently skipped. This
// is used to record that an ad was processed but could not be indexed due to a
// permanent error (decode failure, malformed, entry chunk error, etc.).
func (ing *Ingester) MarkAdSkipped(publisher peer.ID, adCid cid.Cid, reason string, frozen bool) error {
	cidStr := adCid.String()
	ctx := context.Background()

	if len(reason) > 256 {
		reason = string([]byte(reason)[:256])
	}

	if err := ing.ds.Put(ctx, datastore.NewKey(adSkipReasonPrefix+cidStr), []byte(reason)); err != nil {
		return err
	}

	return ing.writeAdMarker(publisher, adCid, adMarkerSkipped, frozen, false)
}

func encodeAdProcessedMarker(marker byte, modifiedAt time.Time) []byte {
	var buf [1 + adProcessedMarkerTimeLen]byte
	buf[0] = marker
	binary.LittleEndian.PutUint64(buf[1:], uint64(modifiedAt.UnixMicro()))
	return buf[:]
}

func (ing *Ingester) writeAdMarker(publisher peer.ID, adCid cid.Cid, marker byte, frozen, mirrored bool) error {
	cidStr := adCid.String()
	ctx := context.Background()
	if frozen {
		err := ing.ds.Put(ctx, datastore.NewKey(adProcessedFrozenPrefix+cidStr), []byte{1})
		if err != nil {
			return err
		}
	}

	err := ing.ds.Put(
		ctx,
		datastore.NewKey(adProcessedPrefix+cidStr),
		encodeAdProcessedMarker(marker, time.Now()),
	)
	if err != nil {
		return err
	}

	if !mirrored || frozen {
		// This ad is processed, so remove it from the datastore.
		err = ing.dsTmp.Delete(ctx, datastore.NewKey(cidStr))
		if err != nil {
			// Log the error, but do not return. Continue on to save the procesed ad.
			log.Errorw("Cannot remove advertisement from datastore", "err", err)
		}
	}

	return ing.ds.Put(ctx, datastore.NewKey(syncPrefix+publisher.String()), adCid.Bytes())
}

// distributeEvents reads a adProcessedEvent, sent by a peer handler, and
// copies the event to all channels in outEventsChans. This delivers the event
// to all onAdProcessed channel readers.
func (ing *Ingester) distributeEvents() {
	for event := range ing.inEvents {
		// Send update to all change notification channels.
		ing.outEventsMutex.Lock()
		pubEventsChans, ok := ing.outEventsChans[event.publisher]
		if ok {
			for _, ch := range pubEventsChans {
				ch <- event
			}
		}
		ing.outEventsMutex.Unlock()
	}
}

// onAdProcessed creates a channel that receives notification when an
// advertisement and all of its content entries have finished syncing.
//
// Doing a manual sync will not always cause a notification if the requested
// advertisement has previously been processed.
//
// Calling the returned cancel function removes the notification channel from
// the list of channels to be notified on changes, and closes the channel to
// allow any reading goroutines to stop waiting on the channel.
func (ing *Ingester) onAdProcessed(peerID peer.ID) (<-chan adProcessedEvent, context.CancelFunc) {
	// Use an infinite size channel so that it is impossible for it to fill
	// before being read. If this channel blocked and then caused
	// distributeEvents to block, that could prevent this channel from being
	// read, causing deadlock.
	cq := chanqueue.New[adProcessedEvent]()
	events := cq.In()
	cancel := func() {
		// Drain channel to prevent deadlock if blocked writes are preventing
		// the mutex from being unlocked.
		go func() {
			for range cq.Out() {
			}
		}()
		ing.outEventsMutex.Lock()
		defer ing.outEventsMutex.Unlock()
		pubEventsChans, ok := ing.outEventsChans[peerID]
		if !ok {
			log.Warnw("Advertisement processed notification already canceled", "peer", peerID)
			return
		}

		for i, ca := range pubEventsChans {
			if ca == events {
				if len(pubEventsChans) == 1 {
					if len(ing.outEventsChans) == 1 {
						ing.outEventsChans = nil
					} else {
						delete(ing.outEventsChans, peerID)
					}
				} else {
					pubEventsChans[i] = pubEventsChans[len(pubEventsChans)-1]
					pubEventsChans[len(pubEventsChans)-1] = nil
					ing.outEventsChans[peerID] = pubEventsChans[:len(pubEventsChans)-1]
				}
				close(events)
				break
			}
		}
	}

	ing.outEventsMutex.Lock()
	defer ing.outEventsMutex.Unlock()

	var pubEventsChans []chan<- adProcessedEvent
	if ing.outEventsChans == nil {
		ing.outEventsChans = make(map[peer.ID][]chan<- adProcessedEvent)
	} else {
		pubEventsChans = ing.outEventsChans[peerID]
	}
	ing.outEventsChans[peerID] = append(pubEventsChans, events)

	return cq.Out(), cancel
}

// metricsUpdate periodically updates metrics. This goroutine exits when
// canceling pending syncs, when Close is called.
func (ing *Ingester) metricsUpdater() {
	t := time.NewTimer(metricsUpdateInterval)
	var prevMhsFromMirror uint64
	for {
		select {
		case <-t.C:
			var usage float64
			usageStats, err := ing.reg.ValueStoreUsage()
			if err != nil {
				log.Errorw("Error getting disk usage", "err", err)
			} else if usageStats != nil {
				usage = usageStats.Percent
			}

			stats.Record(context.Background(),
				metrics.PercentUsage.M(usage))

			if ing.mirror.canRead() {
				mhsFromMirror := ing.MultihashesFromMirror()
				if mhsFromMirror != prevMhsFromMirror {
					log.Infow("Multihashes from mirror", "count", mhsFromMirror)
					prevMhsFromMirror = mhsFromMirror
				}
			}

			t.Reset(metricsUpdateInterval)
		case <-ing.closePendingSyncs:
			// If closing pending syncs, then close metrics updater as well.
			t.Stop()
			return
		}
	}
}

// removePublisher removes data for the identified publisher. This is done as
// part of removing a provider.
func (ing *Ingester) removePublisher(ctx context.Context, publisherID peer.ID) error {
	if publisherID.Validate() != nil {
		// Invalid publisher ID, registered provider never got a published ad.
		return nil
	}
	ing.sub.RemoveHandler(publisherID)
	err := ing.ds.Delete(ctx, datastore.NewKey(syncPrefix+publisherID.String()))
	if err != nil {
		return fmt.Errorf("could not remove latest sync for publisher %s: %w", publisherID, err)
	}
	return nil
}

func (ing *Ingester) autoSync() {
	var waitSyncs sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		// Cancel in-progress syncs started by autoSync, wait for them to
		// finish, and then signal that autoSync is done.
		cancel()
		waitSyncs.Wait()
		close(ing.autoSyncDone)
	}()

	var autoSyncMutex sync.Mutex
	autoSyncInProgress := map[peer.ID]struct{}{}

	for {
		var provInfo *registry.ProviderInfo
		var ok bool
		select {
		case provInfo, ok = <-ing.reg.SyncChan():
			if !ok {
				return
			}
		case <-ing.workersCtx.Done():
			return
		}

		if provInfo.Deleted() {
			if err := ing.removePublisher(ctx, provInfo.Publisher); err != nil {
				log.Errorw("Error removing publisher", "err", err, "provider", provInfo.AddrInfo.ID)
			}
			go func(provID peer.ID) {
				if err := ing.indexer.RemoveProvider(ctx, provID); err != nil {
					log.Errorw("Error removing provider", "err", err, "provider", provID)
				}
			}(provInfo.AddrInfo.ID)
			continue
		}

		// If the provider has a stop cid, then that is the point to resume
		// handoff from. Mark that advertisement as processed so that future
		// indexing will proceed from that point forward.
		if stopCid := provInfo.StopCid(); stopCid != cid.Undef {
			err := ing.markAdProcessed(provInfo.Publisher, stopCid, false, false)
			if err != nil {
				// This error would cause the ingestion of everything from the
				// publisher from the handoff, and is a critical failure. It
				// also means that the datastore is failing to store data, so
				// likely nothing else is working.
				log.Errorw("Failed to mark ad from handoff as processed", "err", err)
				continue
			}
		}

		autoSyncMutex.Lock()
		_, already := autoSyncInProgress[provInfo.AddrInfo.ID]
		if already {
			log.Infow("Auto-sync already in progress", "provider", provInfo.AddrInfo.ID)
			autoSyncMutex.Unlock()
			continue
		}
		autoSyncInProgress[provInfo.AddrInfo.ID] = struct{}{}
		autoSyncMutex.Unlock()

		// Attempt to sync the provider at its last know publisher, in a
		// separate goroutine.
		waitSyncs.Add(1)
		go func(pubID peer.ID, pubAddr multiaddr.Multiaddr, provID peer.ID) {
			defer func() {
				autoSyncMutex.Lock()
				delete(autoSyncInProgress, provID)
				autoSyncMutex.Unlock()
				waitSyncs.Done()
			}()
			log := log.With("publisher", pubID, "addr", pubAddr)
			// Log provider ID if not the same as publisher ID.
			if provID != pubID {
				log = log.With("provider", provID)
			}
			log.Info("Auto-syncing the latest advertisement with publisher")

			// Sync from the last fully processed advertisement and not the
			// last seen advertisement.
			if _, err := ing.setSyncStop(pubID); err != nil {
				log.Errorw("Cannot set the stop node of the sync", "err", err)
			}
			peerInfo := peer.AddrInfo{
				ID:    pubID,
				Addrs: []multiaddr.Multiaddr{pubAddr},
			}
			_, err := ing.sub.SyncAdChain(ctx, peerInfo)
			if err != nil {
				log.Errorw("Failed to auto-sync with publisher", "err", err)
				ing.reg.SetLastError(provID, fmt.Errorf("auto-sync failed: %s", err))
				return
			}
			ing.reg.Saw(provID, true)
		}(provInfo.Publisher, provInfo.PublisherAddr, provInfo.AddrInfo.ID)
	}
}

// GetLatestSync gets the latest CID synced for the peer. If no error is
// returned, then returned CID is never cid.Undef.
func (ing *Ingester) GetLatestSync(publisherID peer.ID) (cid.Cid, error) {
	b, err := ing.ds.Get(context.Background(), datastore.NewKey(syncPrefix+publisherID.String()))
	if err != nil {
		if err == datastore.ErrNotFound {
			return cid.Undef, nil
		}
		return cid.Undef, err
	}
	// Returns error if b is nil or empty.
	_, c, err := cid.CidFromBytes(b)
	return c, err
}

// setSyncStop sets the stop node of dagsync's next sync of the publisher to
// the publisher's newest processed advertisement, and returns that CID, or
// cid.Undef when none is processed.
//
// dagsync sets the stop node to the head of a chain when the chain is
// fetched, before it is processed. When processing fails, a sync that stops
// at that head fetches nothing. When no advertisement of the publisher is
// processed, dagsync removes the stop node, and the next sync is a first
// sync, limited by the first sync depth.
func (ing *Ingester) setSyncStop(publisherID peer.ID) (cid.Cid, error) {
	latest, err := ing.GetLatestSync(publisherID)
	if err != nil {
		return cid.Undef, err
	}
	return latest, ing.sub.SetLatestSync(publisherID, latest)
}

// resetSyncStop sets dagsync's stop node back to the newest processed
// advertisement after a chain whose head was not processed, so that the
// next sync fetches the unprocessed part again. That includes a sync started
// by an announce, which does not set the stop node itself. A chain whose head
// is processed keeps the head as the stop node.
func (ing *Ingester) resetSyncStop(ctx context.Context, syncFinished dagsync.SyncFinished) {
	state, err := ing.adAlreadyProcessed(ctx, syncFinished.Cid)
	if err == nil && state.Processed {
		return
	}
	if _, err = ing.setSyncStop(syncFinished.PeerID); err != nil {
		log.Errorw("Cannot reset the stop node of the next sync", "err", err, "publisher", syncFinished.PeerID)
	}
}

// getLastKnownSync returns the CID of the last fully processed advertisement
// and a boolean indicating that a defined CID was successfully found.
func (ing *Ingester) getLastKnownSync(publisherID peer.ID) (cid.Cid, bool) {
	c, err := ing.GetLatestSync(publisherID)
	if err != nil {
		log.Errorw("Error getting last knonw sync", "err", err)
		return cid.Undef, false
	}
	return c, true
}

func (ing *Ingester) RunWorkers(n int) {
	ing.reg.SetMaxPoll(n / 2)
	for n > ing.workerPoolSize {
		// Start worker.
		ing.waitForWorkers.Add(1)
		go ing.ingestWorker(ing.workersCtx, ing.syncFinishedEvents, ing.nextWorkerNum)
		ing.workerPoolSize++
		ing.nextWorkerNum++
	}
	for n < ing.workerPoolSize {
		// Stop worker.
		ing.stopWorker <- struct{}{}
		ing.workerPoolSize--
	}
}

// ingestWorker processes events from dagsync.Subscriber, signaling that an
// advertisement chain has been synced. Provider work assignments are created
// from raw advertisement chains, and processed by ingestWorker. Work
// assignments are processed preferentially over new advertisement chains.
func (ing *Ingester) ingestWorker(ctx context.Context, syncFinishedEvents <-chan dagsync.SyncFinished, wkrNum int) {
	log := log.With("worker", wkrNum)
	log.Info("started ingest worker")
	defer ing.waitForWorkers.Done()

	for {
		log.Debug("ingest worker waiting for event")

		select {
		case event, ok := <-syncFinishedEvents:
			if !ok {
				log.Info("ingest worker exiting, sync finished events closed")
				return
			}

			ing.ingestWorkerWorkUnit(ctx, event, wkrNum)

		case <-ctx.Done():
			log.Info("ingest worker canceled")
			return

		case <-ing.stopWorker:
			log.Info("ingest worker stopped")
			return
		}
	}
}

func (ing *Ingester) ingestWorkerWorkUnit(ctx context.Context, event dagsync.SyncFinished, wkrNum int) {
	pubID := event.PeerID

	if event.Err != nil {
		provID, ok := ing.reg.ProviderByPublisher(pubID)
		if ok {
			log.Debug("Setting last error for provider", "worker", wkrNum, "provider", provID, "publisher", pubID)
			ing.reg.SetLastError(provID, event.Err)
		}
		// dagsync releases the publisher's sync gate itself when a sync
		// fails, so the gate may now belong to a later sync
		return
	}

	log.Debugw("ingest worker processing raw ad chain", "worker", wkrNum, "publisher", pubID)

	if ing.putNextSyncFin(event) {
		// Ad chain for this publisher is already being processed.
		// To avoid processing the same publisher in parallel, putNextSyncFin pushes the event to
		// the syncInProgress map. The worker that is currently processing event of the publisher
		// will pick up our event in the loop below through getNextSyncFin.
		log.Debugw("Ad chain already being processed, queued ad chain event", "worker", wkrNum, "publisher", pubID)
		return
	}

	stats.Record(ctx, metrics.AdIngestActive.M(int64(ing.workersActive.Add(1))))

	for syncFin := ing.getNextSyncFin(pubID); syncFin != nil; syncFin = ing.getNextSyncFin(pubID) {
		// Note as there's a new gate preventing sync for the same publisher from happening while
		// the processing is in progress, the likelihood of enqueneing new event while processing is
		// practically impossible. This code is left here so that if the gate is ever removed, the code
		// is still correct.
		ing.processRawAdChain(ctx, *syncFin, wkrNum)
		ing.resetSyncStop(ctx, *syncFin)
		ing.sub.UnblockSync(pubID)
	}

	stats.Record(ctx, metrics.AdIngestActive.M(int64(ing.workersActive.Add(-1))))
}

func (ing *Ingester) putNextSyncFin(event dagsync.SyncFinished) bool {
	pubID := event.PeerID

	ing.syncInProgressMu.Lock()
	defer ing.syncInProgressMu.Unlock()

	_, inProgress := ing.syncInProgress[pubID]
	ing.syncInProgress[pubID] = &event

	return inProgress
}

func (ing *Ingester) getNextSyncFin(pubID peer.ID) *dagsync.SyncFinished {
	ing.syncInProgressMu.Lock()
	defer ing.syncInProgressMu.Unlock()

	syncFin := ing.syncInProgress[pubID]
	if syncFin == nil {
		// Last event was processed, and the next one was not overwritten,
		// so delete the entry as there is no next event to process.
		delete(ing.syncInProgress, pubID)
	} else {
		// Do not delete yet as the existence of an entry, even if nil,
		// indicates that the publisher is still being processed.
		ing.syncInProgress[pubID] = nil
	}

	return syncFin
}

// providerContext identifies one context of one provider. A removal ad
// removes only its own provider's context.
type providerContext struct {
	provider  peer.ID
	contextID string
}

// adChain holds the unprocessed advertisements of a synced chain, newest
// first, as collected by collectAdChain.
type adChain struct {
	ads []adInfo
	// provAddrs holds, for each provider, the addresses of its newest ad
	// that has addresses.
	provAddrs map[peer.ID][]string
	// total counts every ad walked, including ads skipped for an undecodable
	// provider ID.
	total   int64
	rmCount int64
}

// processRawAdChain ingests the unprocessed advertisements of a synced chain.
// It collects them from the head back to the first ad already processed, then
// ingests them in chain order, oldest first, and stops the chain at the first
// transient error. So an ad is never marked processed while an older ad of the
// same chain that the walk reached is not, even when the chain carries ads of
// several providers. The walk ends early only at an ad that is not in the
// datastore, as at the end of a depth-limited sync, or that does not decode,
// and the older ads are then left unprocessed.
//
// Each run of consecutive ads of one provider is ingested while that provider
// is claimed, so no other chain ingests ads of the provider at the same time.
// An ad another chain has processed in the meantime is skipped.
//
// One terminal adProcessedEvent, with headAdCid set to the chain head, is sent
// on every return. On failure its adCid is the ad that failed, if there is one.
// It is the only event that names the head as its adCid (see
// sendAdProcessed).
func (ing *Ingester) processRawAdChain(ctx context.Context, syncFinished dagsync.SyncFinished, wkrNum int) {
	publisher := syncFinished.PeerID
	headAdCid := syncFinished.Cid

	var failedAd cid.Cid
	var chainErr error
	defer func() {
		event := adProcessedEvent{
			publisher: publisher,
			headAdCid: headAdCid,
			adCid:     headAdCid,
			err:       chainErr,
		}
		if chainErr != nil && failedAd != cid.Undef {
			event.adCid = failedAd
		}
		ing.inEvents <- event
	}()

	if syncFinished.Count == 0 {
		// Attempted sync, but already up to data. Nothing to do.
		ing.EndScan(publisher, nil)
		return
	}

	log := log.With("publisher", publisher, "worker", wkrNum)
	log.Infow("Advertisement chain synced", "length", syncFinished.Count)

	chain, failedAd, chainErr := ing.collectAdChain(ctx, headAdCid, log)
	// The walk reads the ads that the scan fetched, so its error is the scan's
	ing.EndScan(publisher, chainErr)
	if chainErr != nil {
		log.Errorw("Cannot collect advertisement chain, not ingesting any of it", "adCid", failedAd, "err", chainErr)
		providers := make(map[peer.ID]struct{})
		for _, ai := range chain.ads {
			providers[ai.provider] = struct{}{}
		}
		ing.recordChainError(ctx, publisher, providers, failedAd, chainErr)
		return
	}

	log.Debugw("Collected ad chain", "ads", len(chain.ads), "rmCount", chain.rmCount)
	stats.Record(ctx,
		metrics.RemoveAdCount.M(ing.totalRmAds.Add(chain.rmCount)),
		metrics.NonRemoveAdCount.M(ing.totalNonRmAds.Add(chain.total-chain.rmCount)))

	if len(chain.ads) == 0 {
		return
	}

	failedAd, chainErr = ing.ingestAdChain(ctx, publisher, headAdCid, chain, wkrNum, log)
}

// adLastError is the error recorded as a provider's last error when ingesting
// the ad failed. The details of an internal error are not shown to users.
func adLastError(adCid cid.Cid, err error) error {
	errText := err.Error()
	if errors.Is(err, errInternal) {
		errText = errInternal.Error()
	}
	return fmt.Errorf("error while ingesting ad %s: %s", adCid, errText)
}

// recordChainError records the error of a chain that stopped at adCid as the
// last error of the given providers, whose ads the chain did not ingest. A
// provider with an error is polled even after recent contact, and polling it
// syncs its publisher, so the chain is synced again. When none of the
// providers is registered, the error goes to a registered provider of the
// publisher instead. Nothing is recorded when the chain was canceled.
func (ing *Ingester) recordChainError(ctx context.Context, publisher peer.ID, providers map[peer.ID]struct{}, adCid cid.Cid, err error) {
	if ctx.Err() != nil || errors.Is(err, context.Canceled) {
		return
	}
	lastErr := adLastError(adCid, err)
	var recorded bool
	for provider := range providers {
		if ing.reg.IsRegistered(provider) {
			ing.reg.SetLastError(provider, lastErr)
			recorded = true
		}
	}
	if !recorded {
		if provider, ok := ing.reg.ProviderByPublisher(publisher); ok {
			ing.reg.SetLastError(provider, lastErr)
		}
	}
}

// collectAdChain walks a synced chain from its head back to the first ad
// already processed, and returns the unprocessed ads, newest first.
//
// An ad that is not in the datastore ends the walk, and the collected ads are
// ingested: a depth-limited sync stops at an ad whose previous ad was not
// fetched. An ad that matches its CID but does not decode ends the walk too,
// since the ads older than it cannot be reached, though the sync's block hook
// already refuses such a block. Any other load error, such as a datastore read
// error or an ad changed after it was stored (errCorruptBlock), and a failed
// read or write of an ad's marker are returned with the ad's CID, and nothing
// of the chain is ingested, so a later sync walks the whole chain again.
func (ing *Ingester) collectAdChain(ctx context.Context, head cid.Cid, log *zap.SugaredLogger) (adChain, cid.Cid, error) {
	chain := adChain{
		provAddrs: map[peer.ID][]string{},
	}
	rmCtxIDs := make(map[providerContext]struct{})

	var nextAdCid cid.Cid
	for c := head; c != cid.Undef; c = nextAdCid {
		adState, err := ing.adAlreadyProcessed(ctx, c)
		if err != nil {
			return chain, c, fmt.Errorf("%w: cannot read advertisement processed state: %w", errInternal, err)
		}
		if adState.Processed {
			// This ad has been processed so all earlier ads already have been
			// processed.
			log.Infow("Remainder of ad chain already processed", "cid", c)
			break
		}

		ad, err := ing.loadAd(c)
		if err != nil {
			stats.Record(context.Background(), metrics.AdLoadError.M(1))
			// Only a missing or undecodable ad ends the walk, with the newer
			// ads still ingested. Any other error fails the chain, so that no
			// newer ad is marked processed in front of an older ad not read.
			if !errors.Is(err, errUnusableBlock) {
				return chain, c, fmt.Errorf("cannot load advertisement: %w", err)
			}
			log.Errorw("Failed to load advertisement CID, skipping all remaining", "cid", c, "err", err)
			break
		}
		if ad.PreviousID != nil {
			nextAdCid = ad.PreviousID.(cidlink.Link).Cid
		} else {
			nextAdCid = cid.Undef
		}
		chain.total++

		providerID, err := peer.Decode(ad.Provider)
		if err != nil {
			log.Errorw("Failed to get provider from ad CID, skipping", "cid", c, "err", err)
			continue
		}
		// If this is the first ad for this provider, then save the provider
		// addresses.
		if _, ok := chain.provAddrs[providerID]; !ok && len(ad.Addresses) != 0 {
			chain.provAddrs[providerID] = ad.Addresses
			log.Debugw("New provider seen in ad stack", "provider", providerID)
		}

		ai := adInfo{
			cid:      c,
			provider: providerID,
			resync:   adState.Resync,
		}

		key := providerContext{provider: providerID, contextID: string(ad.ContextID)}
		if ad.IsRm {
			rmCtxIDs[key] = struct{}{}
			chain.rmCount++
		} else if _, ok := rmCtxIDs[key]; ok {
			// This ad was deleted by a later remove.
			ai.skip = true
		}

		if !adState.Known {
			// A datastore that cannot take this write is not trusted with the
			// chain's later writes either, so the chain is retried later.
			if err := ing.markAdUnprocessed(c, false); err != nil {
				return chain, c, fmt.Errorf("%w: cannot mark advertisement unprocessed: %w", errInternal, err)
			}
		}

		chain.ads = append(chain.ads, ai)
		if len(chain.ads)%1000 == 0 {
			log.Debugf("Added %d ads to stack", len(chain.ads))
		}
	}
	return chain, cid.Undef, nil
}

// writeMirrorHead removes the provider's head from heads and, when the mirror
// is writable and the head ad is not a resync, writes it to the mirror. So each
// provider's head is written at most once per chain.
func (ing *Ingester) writeMirrorHead(ctx context.Context, heads map[peer.ID]adInfo, provider peer.ID, log *zap.SugaredLogger) {
	head, ok := heads[provider]
	if !ok {
		return
	}
	delete(heads, provider)
	if !ing.mirror.canWrite() || head.resync {
		return
	}
	if _, err := ing.mirror.writeHead(ctx, head.cid, provider); err != nil {
		log.Errorw("Cannot write publisher head", "provider", provider, "err", err)
	}
}

// providerClaimer returns a pair of functions that hold at most one provider
// claim at a time. claim releases the provider claimed before, if it is
// another one, and claims the given one. While another chain is ingesting that
// provider, claim waits for it to be released, for up to providerBusyWait or
// until ctx ends, and then returns an error and holds no claim. It never waits
// while it holds a claim, so chains cannot deadlock. release releases the
// claim held, if any. A wait is logged to log.
//
// Claims in providersBusy are taken and released only through this function.
func (ing *Ingester) providerClaimer(ctx context.Context, log *zap.SugaredLogger) (claim func(provider peer.ID) error, release func()) {
	var claimed peer.ID

	// switchClaim releases the claim held and tries to claim provider. When
	// another chain holds provider, it returns the channel that is closed
	// when that chain releases it.
	switchClaim := func(provider peer.ID) <-chan struct{} {
		ing.providersBusyMu.Lock()
		defer ing.providersBusyMu.Unlock()

		if claimed != "" {
			close(ing.providersBusy[claimed])
			delete(ing.providersBusy, claimed)
			claimed = ""
		}

		if provider == "" {
			return nil
		}

		if released, busy := ing.providersBusy[provider]; busy {
			return released
		}

		ing.providersBusy[provider] = make(chan struct{})
		claimed = provider
		return nil
	}

	claim = func(provider peer.ID) error {
		if provider == claimed {
			return nil
		}

		waitCtx, cancel := context.WithTimeoutCause(
			ctx,
			ing.providerBusyWait,
			fmt.Errorf("%w: %s", errProviderBusy, provider),
		)
		defer cancel()

		for {
			released := switchClaim(provider)
			if released == nil {
				return nil
			}
			log.Infow("Waiting for a provider that another chain is ingesting", "provider", provider)
			select {
			case <-released:
				// The provider was released; try to claim it again
			case <-waitCtx.Done():
				return context.Cause(waitCtx)
			}
		}
	}
	release = func() {
		// Releasing never fails
		_ = switchClaim("")
	}
	return claim, release
}

// ingestAdChain ingests the collected ads in chain order, oldest first. It
// stops at the first transient error and returns it with the CID of the ad
// that failed. Ads skipped for a permanent error are marked skipped and do not
// stop the chain.
//
// The provider of each run of consecutive ads is claimed before the run, and
// released before the next provider is claimed, so the chain never waits for a
// provider while it holds another. When another chain is ingesting a provider,
// the chain waits for it at the first ad of its run, for up to
// providerBusyWait, and then stops there.
func (ing *Ingester) ingestAdChain(ctx context.Context, publisher peer.ID, headAdCid cid.Cid, chain adChain, wkrNum int, log *zap.SugaredLogger) (failedAd cid.Cid, err error) {
	ads := chain.ads
	// A provider's head is its newest ad in this chain. The ads are newest
	// first, so it is the first ad of the provider.
	headProviders := make(map[peer.ID]peer.AddrInfo)
	mirrorHeads := make(map[peer.ID]adInfo)
	// adsLeft counts each provider's ads not yet taken by the loop below. A
	// provider's lag is its own ads left after the ad being ingested, so its
	// newest ad in the chain has lag 0.
	adsLeft := make(map[peer.ID]int)
	for _, ai := range ads {
		adsLeft[ai.provider]++
		if _, ok := headProviders[ai.provider]; ok {
			continue
		}
		headProviders[ai.provider] = peer.AddrInfo{
			ID:    ai.provider,
			Addrs: stringsToMultiaddrs(chain.provAddrs[ai.provider]),
		}
		mirrorHeads[ai.provider] = ai
		ing.reg.Saw(ai.provider, false)
	}

	claim, release := ing.providerClaimer(ctx, log)
	defer release()

	skip500EntsErr := ing.skip500EntsErr.Load()

	total := len(ads)
	log.Infow("Running worker on ad chain", "headAdCid", headAdCid, "numAdsToProcess", total)
	syncStatus := ing.SyncStatusFor(publisher)
	syncStatus.BeginProcessing(total)
	defer func() {
		ing.EndProcessing(publisher, err)
	}()

	// An ad is removed from ads once it is done, so when the chain stops, ads
	// holds the ads it did not ingest: the one that failed and the newer ones.
	defer func() {
		if err == nil {
			return
		}

		// Record the error on the providers whose ads were not ingested
		providers := make(map[peer.ID]struct{})
		for _, ai := range ads {
			providers[ai.provider] = struct{}{}
		}
		ing.recordChainError(ctx, publisher, providers, failedAd, err)
	}()

	var count int
	// The ads are newest first, so iterate from the end, oldest to newest.
	for ; len(ads) != 0; ads = ads[:len(ads)-1] {
		ai := ads[len(ads)-1]
		count++
		adsLeft[ai.provider]--

		if ctx.Err() != nil {
			log.Infow("Ingest worker canceled while processing ads", "err", ctx.Err())
			return ai.cid, ctx.Err()
		}

		if err = claim(ai.provider); err != nil {
			log.Errorw("Cannot claim provider. Bailing early, not ingesting later ads.", "provider", ai.provider, "err", err)
			return ai.cid, err
		}
		// The head is written under the claim, so a chain that stops before
		// it ingests the provider's ads does not replace the provider's head
		// written by the chain that ingests them.
		ing.writeMirrorHead(ctx, mirrorHeads, ai.provider, log)

		// Read for each ad, after the claim that may wait, so that a freeze
		// applies from the next ad on. The ad's ingestion and its marker use
		// the same value.
		frozen := ing.reg.Frozen()

		adState, err := ing.adAlreadyProcessed(ctx, ai.cid)
		if err != nil {
			log.Errorw("Failed to check if advertisement is processed. Bailing early, not ingesting later ads.", "adCid", ai.cid, "err", err)
			return ai.cid, fmt.Errorf("%w: cannot read advertisement processed state: %w", errInternal, err)
		}
		if adState.Processed {
			log.Infow("Skipping advertisement that has already been processed",
				"adCid", ai.cid,
				"progress", fmt.Sprintf("%d of %d", count, total))
			continue
		}

		// If this ad is skipped because it gets deleted later in the chain,
		// then mark this ad as processed.
		if ai.skip {
			log.Infow("Skipping advertisement with deleted context",
				"adCid", ai.cid,
				"provider", ai.provider,
				"progress", fmt.Sprintf("%d of %d", count, total))

			if err = ing.markAdProcessed(publisher, ai.cid, frozen, false); err != nil {
				log.Errorw("Failed to mark ad as processed. Bailing early, not ingesting later ads.", "adCid", ai.cid, "err", err)
				return ai.cid, fmt.Errorf("%w: cannot mark advertisement processed: %w", errInternal, err)
			}
			// Do not write removed ads to mirror. They are not read during
			// indexing, and those deleted in the future are removed by GC.
			ing.sendAdProcessed(publisher, headAdCid, ai.cid)
			continue
		}

		lag := adsLeft[ai.provider]
		log.Infow("Processing advertisement",
			"adCid", ai.cid,
			"provider", ai.provider,
			"progress", fmt.Sprintf("%d of %d", count, total),
			"lag", lag)

		syncStatus.SetCurrentAd(ai.cid, count)

		hasEnts, adDataSource, location, err := ing.ingestAd(ctx, publisher, ai.cid, ai.resync, frozen, lag, headProviders[ai.provider], wkrNum)
		skipReason := ""
		if err != nil {
			syncStatus.IncError()
			var adIngestErr adIngestError
			if errors.As(err, &adIngestErr) {
				switch adIngestErr.state {
				case adIngestDecodingErr, adIngestMalformedErr, adIngestEntryChunkErr, adIngestContentNotFound:
					// These error cases are permanent. If retried later the same
					// error will happen. So log and drop this error.
					log.Errorw("Skipping ad because of a permanent error", "adCid", ai.cid, "err", err, "errKind", adIngestErr.state)
					stats.Record(context.Background(), metrics.AdIngestSkippedCount.M(1))
					skipReason = adIngestErr.Error()
					err = nil
				case adIngestSyncEntriesErr:
					if skip500EntsErr && strings.Contains(err.Error(), "failed to sync first entry") && strings.Contains(err.Error(), ": 500") {
						log.Errorw("Skipping ad because of a permanent 500 error", "adCid", ai.cid, "err", err, "errKind", adIngestErr.state)
						stats.Record(context.Background(), metrics.AdIngestSkippedCount.M(1))
						skipReason = adIngestErr.Error()
						err = nil
					}
				}
				stats.RecordWithOptions(context.Background(),
					stats.WithMeasurements(metrics.AdIngestErrorCount.M(1)),
					stats.WithTags(tag.Insert(metrics.ErrKind, string(adIngestErr.state))))
			} else {
				stats.RecordWithOptions(context.Background(),
					stats.WithMeasurements(metrics.AdIngestErrorCount.M(1)),
					stats.WithTags(tag.Insert(metrics.ErrKind, "other error")))
			}

			// If err still not nil, then this is a non-permanent type of error.
			if err != nil {
				log.Errorw("Error while ingesting ad. Bailing early, not ingesting later ads.", "adCid", ai.cid, "err", err, "adsLeftToProcess", len(ads))
				return ai.cid, err
			}
		} else {
			// No error at all, this ad was processed successfully.
			stats.Record(context.Background(), metrics.AdIngestSuccessCount.M(1))
			if hasEnts {
				stats.RecordWithOptions(context.Background(),
					stats.WithMeasurements(metrics.AdLoadSourceCount.M(1)),
					stats.WithTags(
						tag.Insert(metrics.AdSource, adDataSource.String()),
						tag.Insert(metrics.Location, location),
					))
			}
		}

		putMirror := hasEnts && ing.mirror.canWrite()
		if skipReason != "" {
			if ing.mirror.canWrite() {
				// A skipped ad is not mirrored, so remove the entries already
				// synced into the datastore, including chunks that held no
				// multihashes. This runs before the ad is marked, because
				// marking removes the ad that lists the entries.
				if err = ing.mirror.cleanupAdData(ctx, ai.cid, false); err != nil {
					log.Errorw("Cannot remove advertisement data from datastore", "err", err)
				}
				putMirror = false
			}
			if err = ing.MarkAdSkipped(publisher, ai.cid, skipReason, frozen); err != nil {
				log.Errorw("Failed to mark ad as skipped. Bailing early, not ingesting later ads.", "adCid", ai.cid, "err", err)
				return ai.cid, fmt.Errorf("%w: cannot mark advertisement skipped: %w", errInternal, err)
			}
		} else {
			if err = ing.markAdProcessed(publisher, ai.cid, frozen, putMirror); err != nil {
				log.Errorw("Failed to mark ad as processed. Bailing early, not ingesting later ads.", "adCid", ai.cid, "err", err)
				return ai.cid, fmt.Errorf("%w: cannot mark advertisement processed: %w", errInternal, err)
			}
		}
		ing.reg.SetLastError(ai.provider, nil)

		if putMirror {
			if adDataSource == adDataSourceMain {
				log.Debug("Removing temporary ad data")
				// Complete CAR already on Main; clean up dsTmp without rewriting.
				err = ing.mirror.cleanupAdData(ctx, ai.cid, false)
				if err != nil {
					log.Errorw("Cannot remove advertisement data from datastore", "err", err)
				}
			} else {
				log.Debug("Writing ad to CAR mirror")
				// Data came from External or the publisher, so any CAR already
				// on Main is broken or missing. Always overwrite it, regardless
				// of OverwriteMirrorOnResync, which only applies to the Main
				// source handled above.
				carInfo, err := ing.mirror.write(ctx, ai.cid, false, false)
				if err != nil {
					if !errors.Is(err, fs.ErrExist) {
						// Log the error, but do not return. Continue on to save the procesed ad.
						log.Errorw("Cannot write advertisement to CAR file", "err", err)
					}
				} else {
					log.Infow("Wrote CAR for advertisement", "path", carInfo.Path, "size", carInfo.Size)
					// Record where the data written to the CAR mirror came from.
					stats.RecordWithOptions(context.Background(),
						stats.WithMeasurements(metrics.AdWriteSourceCount.M(1)),
						stats.WithTags(
							tag.Insert(metrics.AdSource, adDataSource.String()),
							tag.Insert(metrics.Location, location),
						))
				}
			}
		}

		log.Debug("Done processing ad")
		ing.sendAdProcessed(publisher, headAdCid, ai.cid)
	}
	return cid.Undef, nil
}

// sendAdProcessed tells waiting Sync calls that adCid, an ad of the chain
// with head headAdCid, is processed. It sends nothing for the head itself: the
// chain's terminal event names the head (see processRawAdChain). A second
// event for the head would be sent after the first, so it could reach a Sync
// of the same publisher that starts in between and end it with this chain's
// result.
func (ing *Ingester) sendAdProcessed(publisher peer.ID, headAdCid, adCid cid.Cid) {
	if adCid == headAdCid {
		return
	}
	ing.inEvents <- adProcessedEvent{
		publisher: publisher,
		headAdCid: headAdCid,
		adCid:     adCid,
	}
}

// GetExposableFilestore returns the filestore that can be exposed to other indexers for reading CAR files.
func (ing *Ingester) GetExposableFilestore() filestore.Interface {
	return ing.mirror.exposableFilestore
}
