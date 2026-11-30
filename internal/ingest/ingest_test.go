package ingest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/ipfs/go-datastore"
	dssync "github.com/ipfs/go-datastore/sync"
	"github.com/ipfs/go-test/random"
	car "github.com/ipld/go-car/v2"
	carstorage "github.com/ipld/go-car/v2/storage"
	"github.com/ipld/go-ipld-prime"
	_ "github.com/ipld/go-ipld-prime/codec/dagjson"
	"github.com/ipld/go-ipld-prime/datamodel"
	"github.com/ipld/go-ipld-prime/linking"
	cidlink "github.com/ipld/go-ipld-prime/linking/cid"
	"github.com/ipni/go-indexer-core"
	"github.com/ipni/go-indexer-core/engine"
	"github.com/ipni/go-indexer-core/store/memory"
	"github.com/ipni/go-libipni/announce"
	"github.com/ipni/go-libipni/announce/p2psender"
	"github.com/ipni/go-libipni/dagsync"
	"github.com/ipni/go-libipni/dagsync/ipnisync"
	dstest "github.com/ipni/go-libipni/dagsync/test"
	schema "github.com/ipni/go-libipni/ingest/schema"
	"github.com/ipni/go-libipni/mautil"
	"github.com/ipni/storetheindex/carstore"
	"github.com/ipni/storetheindex/config"
	"github.com/ipni/storetheindex/filestore"
	"github.com/ipni/storetheindex/internal/metrics"
	"github.com/ipni/storetheindex/internal/registry"
	"github.com/ipni/storetheindex/test/typehelpers"
	"github.com/libp2p/go-libp2p"
	crypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	p2ptest "github.com/libp2p/go-libp2p/core/test"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/require"
	"go.opencensus.io/stats/view"
)

const (
	testRetryInterval = 100 * time.Millisecond
	testRetryTimeout  = 5 * time.Second

	testEntriesChunkCount = 3
	testEntriesChunkSize  = 15

	// Chain used by CAR-mirror ingest tests: 3 ads, each with 5 entry chunks
	// of 10 multihashes.
	carTestAdCount         = 3
	carTestChunkCount      = 5
	carTestEntriesPerChunk = 10
	carTestMirrorMHs       = carTestAdCount * carTestChunkCount * carTestEntriesPerChunk
)

var (
	defaultTestIngestConfig = config.Ingest{
		AdvertisementDepthLimit: 100,
		EntriesDepthLimit:       100,
		IngestWorkerCount:       2,
		PubSubTopic:             "test/ingest",
		SyncTimeout:             config.Duration(time.Minute),
		SyncSegmentDepthLimit:   1, // By default run all tests using segmented sync.
	}
)

func TestSubscribe(t *testing.T) {
	te := setupTestEnv(t, true)

	// Check that we sync with an ad chain
	adHead := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 100, Seed: 1},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 2},
		}}.Build(t, te.publisherLinkSys, te.publisherPriv)

	te.publisher.SetRoot(adHead.(cidlink.Link).Cid)
	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}
	ctx := t.Context()
	_, err := te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)
	mhs := typehelpers.AllMultihashesFromAdLink(t, adHead, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), mhs)

	// Check that we sync if the publisher gives us another provider instead.
	someOtherProviderPriv, _, err := p2ptest.RandTestKeyPair(crypto.Ed25519, 256)
	require.NoError(t, err)
	adHead = typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 3},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 100, Seed: 4},
		}}.Build(t, te.publisherLinkSys, someOtherProviderPriv)
	te.publisher.SetRoot(adHead.(cidlink.Link).Cid)

	_, err = te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	someOtherProvider, err := peer.IDFromPrivateKey(someOtherProviderPriv)
	require.NoError(t, err)
	mhs = typehelpers.AllMultihashesFromAdLink(t, adHead, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, someOtherProvider, mhs)

	// Check that we don't ingest from ads that aren't signed.
	someOtherProviderPriv, _, err = p2ptest.RandTestKeyPair(crypto.Ed25519, 256)
	require.NoError(t, err)
	adHead = typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 5},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 100, Seed: 6},
		}}.BuildWithFakeSig(t, te.publisherLinkSys, someOtherProviderPriv)
	mhs = typehelpers.AllMultihashesFromAdLink(t, adHead, te.publisherLinkSys)

	// No mhs should have been saved for related index because the ad wasn't signed
	for x := range mhs {
		_, b, _ := te.ingester.indexer.Get(mhs[x])
		require.False(t, b)
	}

	// Check that we don't ingest from blocked peers
	someOtherProviderPriv, _, err = p2ptest.RandTestKeyPair(crypto.Ed25519, 256)
	require.NoError(t, err)
	adHead = typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 100, Seed: 7},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 8},
		}}.Build(t, te.publisherLinkSys, someOtherProviderPriv)

	someOtherProvider, err = peer.IDFromPrivateKey(someOtherProviderPriv)
	require.NoError(t, err)

	te.reg.BlockPeer(te.pubHost.ID())
	te.reg.BlockPeer(someOtherProvider)

	te.publisher.SetRoot(adHead.(cidlink.Link).Cid)

	// We are manually syncing here to not rely on the pubsub mechanism inside a test.
	// This will fetch the add and put it into our datastore, but will not process it.
	_, err = te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	var aiErr adIngestError
	require.ErrorAs(t, err, &aiErr)
	require.ErrorIs(t, err, registry.ErrNotAllowed)

	mhs = typehelpers.AllMultihashesFromAdLink(t, adHead, te.publisherLinkSys)
	// Check that we don't have any MHs for this blocked provider
	for x := range mhs {
		_, b, _ := te.ingester.indexer.Get(mhs[x])
		require.False(t, b)
	}
}

type blockList struct {
	mu   sync.Mutex
	list map[cid.Cid]bool
}

func (b *blockList) add(c cid.Cid) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.list[c] = true
}

func (b *blockList) rm(c cid.Cid) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.list, c)
}

type errReader struct{}

func (e *errReader) Read([]byte) (int, error) {
	return 0, errors.New("blocked read")
}

func failBlockedRead(l datamodel.Link, fallback func(linking.LinkContext, datamodel.Link) (io.Reader, error)) (io.Reader, error) {
	// Returning an error here will cause a "content not found" will cause the
	// ad will be skipped without failing the sync. So, return an io.Reader
	// that will return an error on calling Read.
	return &errReader{}, nil
}

func blockableLinkSys(afterBlock func(datamodel.Link, func(linking.LinkContext, datamodel.Link) (io.Reader, error)) (io.Reader, error)) (opt func(teo *testEnvOpts), blockedReads *blockList, hitBlockedRead chan cid.Cid) {
	blockedReads = &blockList{list: make(map[cid.Cid]bool)}
	hitBlockedRead = make(chan cid.Cid)
	return func(teo *testEnvOpts) {
			teo.publisherLinkSysFn = func(ds datastore.Batching) ipld.LinkSystem {
				lsys := cidlink.DefaultLinkSystem()
				backendLsys := mkProvLinkSystem(ds)

				lsys.StorageWriteOpener = backendLsys.StorageWriteOpener
				lsys.StorageReadOpener = func(lc linking.LinkContext, l datamodel.Link) (io.Reader, error) {
					blockedReads.mu.Lock()
					isBlocked := blockedReads.list[l.(cidlink.Link).Cid]
					blockedReads.mu.Unlock()
					if isBlocked {
						fmt.Println("blocked read")
						hitBlockedRead <- l.(cidlink.Link).Cid
						if afterBlock != nil {
							return afterBlock(l, backendLsys.StorageReadOpener)
						}
					}
					return backendLsys.StorageReadOpener(lc, l)
				}

				return lsys
			}
		},
		blockedReads,
		hitBlockedRead
}

func TestFailDuringResync(t *testing.T) {
	blockableLsysOpt, blockedReads, hitBlockedRead := blockableLinkSys(failBlockedRead)
	te := setupTestEnv(t, true, blockableLsysOpt)
	adHead := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 1},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 2},
		}}.Build(t, te.publisherLinkSys, te.publisherPriv)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	te.publisher.SetRoot(adHead.(cidlink.Link).Cid)

	allMHs := typehelpers.AllMultihashesFromAdLink(t, adHead, te.publisherLinkSys)
	allAds := typehelpers.AllAds(t, typehelpers.AdFromLink(t, adHead, te.publisherLinkSys), te.publisherLinkSys)
	prevAd := allAds[1]
	blockedReads.add(prevAd.Entries.(cidlink.Link).Cid)

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}
	c, err := te.ingester.Sync(ctx, peerInfo, 1, false, cid.Undef)
	require.NoError(t, err)
	require.Equal(t, adHead.(cidlink.Link).Cid, c)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMHs[1:])
	requireNotIndexed(t, te.ingester.indexer, te.pubHost.ID(), allMHs[0:1])

	// resync. We'll fail when we are processing head ad
	wait := make(chan struct{})
	go func() {
		defer close(wait)
		_, err := te.ingester.Sync(ctx, peerInfo, 2, true, cid.Undef)
		require.Error(t, err)
	}()
	<-hitBlockedRead
	<-wait
	// We failed to index the first ad
	requireNotIndexed(t, te.ingester.indexer, te.pubHost.ID(), allMHs[0:1])
	// We still have the mhs from the head ad.
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMHs[1:])

	pinfo, ok := te.reg.ProviderInfo(te.pubHost.ID())
	require.True(t, ok)
	require.Equal(t, 1, pinfo.Lag)

	latestSync, err := te.ingester.GetLatestSync(te.pubHost.ID())
	require.NoError(t, err)
	require.Equal(t, adHead.(cidlink.Link).Cid, latestSync)

	// Now we'll resync again and we should succeed.
	blockedReads.rm(prevAd.Entries.(cidlink.Link).Cid)
	_, err = te.ingester.Sync(ctx, peerInfo, 2, true, cid.Undef)
	require.NoError(t, err)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMHs)
}

func TestFirstAdMissingAddrs(t *testing.T) {
	te := setupTestEnv(t, true)

	cCid := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 1, Addrs: []string{}},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 2},
		}}.Build(t, te.publisherLinkSys, te.publisherPriv)

	cAdNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, cCid, schema.AdvertisementPrototype)
	require.NoError(t, err)
	cAd, err := schema.UnwrapAdvertisement(cAdNode)
	require.NoError(t, err)

	te.publisher.SetRoot(cCid.(cidlink.Link).Cid)

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}
	ctx := t.Context()
	_, err = te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	allMhs := typehelpers.AllMultihashesFromAdChain(t, cAd, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)
}

func TestRestartDuringSync(t *testing.T) {
	blockableLsysOpt, blockedReads, hitBlockedRead := blockableLinkSys(failBlockedRead)

	te := setupTestEnv(t, true, blockableLsysOpt)

	cCid := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 100, Seed: 1},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 2},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 3},
		}}.Build(t, te.publisherLinkSys, te.publisherPriv)

	cAdNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, cCid, schema.AdvertisementPrototype)
	require.NoError(t, err)
	cAd, err := schema.UnwrapAdvertisement(cAdNode)
	require.NoError(t, err)

	// We have a chain of 3 ads, A<-B<-C. We'll SetRoot to be B. Sync the
	// ingester, then kill the ingester when it tries to process B but after it
	// processes A. Then we'll bring the ingester up again and update root to be
	// C, and see if we index everything (A, B, C) correctly.
	allAds := typehelpers.AllAds(t, cAd, te.publisherLinkSys)
	aAd := allAds[2]
	bAd := allAds[1]
	require.Equal(t, allAds[0], cAd)

	blockedReads.add(bAd.Entries.(cidlink.Link).Cid)

	bCid := cAd.PreviousID

	ctx := t.Context()
	te.publisher.SetRoot(bCid.(cidlink.Link).Cid)

	sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}

	go func() {
		_, err := te.ingester.Sync(sctx, peerInfo, 0, false, cid.Undef)
		// Error may be a number of different errors depending on where in the
		// sync process the service is closed. So, just check that there is an
		// error.
		require.Error(t, err)
	}()

	// The ingester tried to sync B, but it was blocked. Now let's stop the ingester.
	<-hitBlockedRead
	te.ingester.Close()
	te.ingester.host.Close()

	aMhs := typehelpers.AllMultihashesFromAdChain(t, aAd, te.publisherLinkSys)
	// Check that we processed A correctly.
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), aMhs)

	blockedReads.rm(bAd.Entries.(cidlink.Link).Cid)

	// We should not have processed B yet.
	bMhs := typehelpers.AllMultihashesFromAd(t, bAd, te.publisherLinkSys)
	requireNotIndexed(t, te.ingester.indexer, te.pubHost.ID(), bMhs, "bMHs should not be indexed yet")

	// Now we bring up the ingester again.
	ingesterHost := dstest.MkTestHost(t, libp2p.Identity(te.ingesterPriv))
	connectHosts(t, te.pubHost, ingesterHost)
	ingester, err := NewIngester(defaultTestIngestConfig, ingesterHost, te.ingester.indexer, mkRegistry(t), te.ingester.ds, te.ingester.dsTmp)
	require.NoError(t, err)
	t.Cleanup(func() {
		ingester.Close()
	})
	te.ingester = ingester

	// And sync to C
	te.publisher.SetRoot(cCid.(cidlink.Link).Cid)
	_, err = te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	allMhs := typehelpers.AllMultihashesFromAdChain(t, cAd, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)
}

func TestFailDuringSync(t *testing.T) {
	t.Parallel()
	blockableLsysOpt, blockedReads, hitBlockedRead := blockableLinkSys(failBlockedRead)

	te := setupTestEnv(t, true, blockableLsysOpt)

	cAdBuilder := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 1}, // A
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 100, Seed: 2},                  // B
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 3}, // C
		}}

	cCid := cAdBuilder.Build(t, te.publisherLinkSys, te.publisherPriv)
	cAdNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, cCid, schema.AdvertisementPrototype)
	require.NoError(t, err)
	cAd, err := schema.UnwrapAdvertisement(cAdNode)
	require.NoError(t, err)

	// We have a chain of 3 ads, A<-B<-C. We'll SetRoot to be B. Sync the
	// ingester, then fail the entries sync when the ingester tries to process B
	// but after it processes A. Then we'll run a sync with head==C and verify if
	// we've processed everything correctly
	allAds := typehelpers.AllAds(t, cAd, te.publisherLinkSys)
	aAd := allAds[2]
	bAd := allAds[1]
	require.Equal(t, allAds[0], cAd)

	aMhs := typehelpers.AllMultihashesFromAd(t, aAd, te.publisherLinkSys)
	bMhs := typehelpers.AllMultihashesFromAd(t, bAd, te.publisherLinkSys)

	blockedReads.add(bAd.Entries.(cidlink.Link).Cid)

	bCid := cAd.PreviousID
	require.NoError(t, err)

	te.publisher.SetRoot(bCid.(cidlink.Link).Cid)

	sctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}

	go func() {
		_, err = te.ingester.Sync(sctx, peerInfo, 0, false, cid.Undef)
		require.Error(t, err)
		// Should see last error since cannot ingest ad entries.
		pInfo, _ := te.reg.ProviderInfo(te.pubHost.ID())
		require.NotEmpty(t, pInfo.LastError)
		t.Log("Last Error:", pInfo.LastError)
	}()
	// The ingester tried to sync B, but it was blocked. Now let's stop the ingester.
	<-hitBlockedRead

	// Check that we processed A correctly.
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), aMhs)

	// We should not have processed B yet.
	requireNotIndexed(t, te.ingester.indexer, te.pubHost.ID(), bMhs)

	blockedReads.rm(bAd.Entries.(cidlink.Link).Cid)
	// And sync to C
	te.publisher.SetRoot(cCid.(cidlink.Link).Cid)

	endCid, err := te.ingester.Sync(sctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)
	require.Equal(t, cCid.(cidlink.Link).Cid, endCid)

	allMhs := typehelpers.AllMultihashesFromAdChain(t, cAd, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)
}

// When ingesting a publisher's first chain fails before any ad is processed,
// dagsync still keeps the chain head as its latest sync. The next Sync must
// fetch and ingest the chain again rather than stop at that head and wait.
func TestSyncAfterFirstChainFails(t *testing.T) {
	blockableLsysOpt, blockedReads, hitBlockedRead := blockableLinkSys(failBlockedRead)
	te := setupTestEnv(t, true, blockableLsysOpt)
	go func() {
		for {
			select {
			case <-hitBlockedRead:
			case <-t.Context().Done():
				return
			}
		}
	}()

	adCid, mhs, providerID, _ := publishRandomIndexAndAdv(t, te.publisher, te.publisherLinkSys, false, nil, cid.Undef)
	adNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, cidlink.Link{Cid: adCid}, schema.AdvertisementPrototype)
	require.NoError(t, err)
	ad, err := schema.UnwrapAdvertisement(adNode)
	require.NoError(t, err)
	entries := ad.Entries.(cidlink.Link).Cid
	blockedReads.add(entries)

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err = te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.Error(t, err)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	state, err := te.ingester.GetAdState(ctx, adCid)
	require.NoError(t, err)
	require.False(t, state.Processed)

	blockedReads.rm(entries)
	c, err := te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)
	require.Equal(t, adCid, c)
	requireIndexedEventually(t, te.ingester.indexer, providerID, mhs)
}

// After a chain whose head is not processed, dagsync's stop node goes back to
// the newest processed ad, or is removed when none is processed. A dagsync
// sync that does not set the stop node itself, as one started by an
// announce, then fetches the chain again.
func TestSyncStopResetAfterFailedChain(t *testing.T) {
	blockableLsysOpt, blockedReads, hitBlockedRead := blockableLinkSys(failBlockedRead)
	te := setupTestEnv(t, true, blockableLsysOpt)
	go func() {
		for {
			select {
			case <-hitBlockedRead:
			case <-t.Context().Done():
				return
			}
		}
	}()
	pubID := te.publisher.ID()
	peerInfo := peer.AddrInfo{ID: pubID, Addrs: te.publisher.Addrs()}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	entriesOf := func(adCid cid.Cid) cid.Cid {
		adNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, cidlink.Link{Cid: adCid}, schema.AdvertisementPrototype)
		require.NoError(t, err)
		ad, err := schema.UnwrapAdvertisement(adNode)
		require.NoError(t, err)
		return ad.Entries.(cidlink.Link).Cid
	}
	// requireStopEventually waits until the stop node is want, or until there
	// is none when want is cid.Undef.
	requireStopEventually := func(want cid.Cid) {
		t.Helper()
		require.Eventually(t, func() bool {
			got := te.ingester.sub.GetLatestSync(pubID)
			if want == cid.Undef {
				return got == nil
			}
			return got == cidlink.Link{Cid: want}
		}, 5*time.Second, 10*time.Millisecond)
	}

	ad1, mhs1, prov1, _ := publishRandomIndexAndAdv(t, te.publisher, te.publisherLinkSys, false, nil, cid.Undef)
	blockedReads.add(entriesOf(ad1))
	_, err := te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.ErrorContains(t, err, "failed to sync first entry")
	requireStopEventually(cid.Undef)

	blockedReads.rm(entriesOf(ad1))
	c, err := te.ingester.sub.SyncAdChain(ctx, peerInfo)
	require.NoError(t, err)
	require.Equal(t, ad1, c)
	requireIndexedEventually(t, te.ingester.indexer, prov1, mhs1)
	requireStopEventually(ad1)

	ad2, _, _, _ := publishRandomIndexAndAdv(t, te.publisher, te.publisherLinkSys, false, nil, ad1)
	blockedReads.add(entriesOf(ad2))
	_, err = te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.ErrorContains(t, err, "failed to sync first entry")
	requireStopEventually(ad1)
}

// Sync returns, rather than wait for an advertisement to be processed, when
// there is nothing to process: the head is the stopAdCid where the sync
// stops, or, without resync, the head is already processed.
func TestSyncReturnsWhenNothingToProcess(t *testing.T) {
	te := setupTestEnv(t, true)
	peerInfo := peer.AddrInfo{ID: te.publisher.ID(), Addrs: te.publisher.Addrs()}
	sync := func(resync bool, stopAdCid cid.Cid) cid.Cid {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		c, err := te.ingester.Sync(ctx, peerInfo, 0, resync, stopAdCid)
		require.NoError(t, err, "resync=%v stopAdCid=%s", resync, stopAdCid)
		return c
	}

	ad1, _, _, _ := publishRandomIndexAndAdv(t, te.publisher, te.publisherLinkSys, false, nil, cid.Undef)
	require.Equal(t, ad1, sync(false, cid.Undef))

	ad2, _, _, _ := publishRandomIndexAndAdv(t, te.publisher, te.publisherLinkSys, false, nil, ad1)
	require.Equal(t, ad2, sync(false, ad2))
	require.Equal(t, ad2, sync(true, ad2))
	state, err := te.ingester.GetAdState(t.Context(), ad2)
	require.NoError(t, err)
	require.False(t, state.Processed)

	require.Equal(t, ad2, sync(false, cid.Undef))
	require.Equal(t, ad2, sync(false, ad1))
}

func TestIngestDoesNotSkipAdIfFirstTryFailed(t *testing.T) {
	// Use this to block the second ingest step from happening while we verify the above
	afterBlockedRead := make(chan struct{})

	blockableLsysOpt, blockedReads, hitBlockedRead := blockableLinkSys(func(l datamodel.Link, fallback func(linking.LinkContext, datamodel.Link) (io.Reader, error)) (io.Reader, error) {
		afterBlockedRead <- struct{}{}
		return failBlockedRead(l, fallback)
	})

	te := setupTestEnv(t, true, blockableLsysOpt)

	// Disable the ingester getting sync finished events, we'll manually run the
	// ingest loop for ease of testing
	te.ingester.cancelOnSyncFinished()
	te.ingester.cancelOnSyncFinished = func() {}
	chainQueue := make(chan dagsync.SyncFinished, 1)
	te.ingester.syncFinishedEvents = chainQueue
	te.ingester.workerPoolSize = 0
	te.ingester.RunWorkers(1)

	cAdBuilder := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 1}, // A
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 100, Seed: 2},                  // B
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 3}, // C
		}}

	cCid := cAdBuilder.Build(t, te.publisherLinkSys, te.publisherPriv)

	cAdNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, cCid, schema.AdvertisementPrototype)
	require.NoError(t, err)
	cAd, err := schema.UnwrapAdvertisement(cAdNode)
	require.NoError(t, err)

	// We have a chain of 3 ads, A<-B<-C. We'll SetRoot to be B. Sync the
	// ingester, then fail the entries sync when the ingester tries to process B
	// but after it processes A. Then we'll run a sync with head==C and verify if
	// we've processed everything correctly
	allAds := typehelpers.AllAds(t, cAd, te.publisherLinkSys)
	aAd := allAds[2]
	bAd := allAds[1]
	require.Equal(t, allAds[0], cAd)

	bEntChunk := bAd.Entries
	blockedReads.add(bAd.Entries.(cidlink.Link).Cid)

	bCid := cAd.PreviousID
	aCid := bAd.PreviousID

	ctx := t.Context()
	te.publisher.SetRoot(cCid.(cidlink.Link).Cid)

	syncFinishedCh, cncl := te.ingester.sub.OnSyncFinished()
	defer cncl()

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}

	// Note that this doesn't start an ingest on the indexer because we removed
	// the OnSyncFinished hook above.
	_, err = te.ingester.sub.SyncAdChain(ctx, peerInfo)
	require.NoError(t, err)
	syncFinishedEvent := waitSyncFinished(t, syncFinishedCh)

	ingesterOnSyncFin, cnclIngesterSyncFin := te.ingester.onAdProcessed(te.pubHost.ID())
	defer cnclIngesterSyncFin()

	go func() {
		chainQueue <- syncFinishedEvent
	}()

	<-hitBlockedRead

	go func() {
		chainQueue <- syncFinishedEvent
	}()

	blockedReads.rm(bEntChunk.(cidlink.Link).Cid)

	aMhs := typehelpers.AllMultihashesFromAdChain(t, aAd, te.publisherLinkSys)
	// Check that we processed A correctly.
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), aMhs)

	// We should not have processed B yet.
	bMhs := typehelpers.AllMultihashesFromAdChain(t, bAd, te.publisherLinkSys)
	require.Error(t, checkAllIndexed(te.ingester.indexer, te.pubHost.ID(), bMhs), "bMHs should not be indexed yet")

	<-afterBlockedRead

	adProcessedEvent := <-ingesterOnSyncFin
	require.NoError(t, adProcessedEvent.err)
	require.Equal(t, aCid.(cidlink.Link).Cid, adProcessedEvent.adCid)

	adProcessedEvent = <-ingesterOnSyncFin
	// B failed to be processed (because we blocked it)
	require.Error(t, adProcessedEvent.err)
	require.Equal(t, bCid.(cidlink.Link).Cid, adProcessedEvent.adCid)

	// The second worker now runs and we see that it processes both b and c
	adProcessedEvent = <-ingesterOnSyncFin
	require.NoError(t, adProcessedEvent.err)
	require.Equal(t, bCid.(cidlink.Link).Cid, adProcessedEvent.adCid)

	adProcessedEvent = <-ingesterOnSyncFin
	require.NoError(t, adProcessedEvent.err)
	require.Equal(t, cCid.(cidlink.Link).Cid, adProcessedEvent.adCid)

	allMhs := typehelpers.AllMultihashesFromAdChain(t, cAd, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)
}

func TestWithDuplicatedEntryChunks(t *testing.T) {
	te := setupTestEnv(t, true)

	chainHead := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 1},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 1},
		},
	}.Build(t, te.publisherLinkSys, te.publisherPriv)

	t.Log("Head is", chainHead)
	adNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, chainHead, schema.AdvertisementPrototype)
	require.NoError(t, err)
	ad, err := schema.UnwrapAdvertisement(adNode)
	require.NoError(t, err)

	te.publisher.SetRoot(chainHead.(cidlink.Link).Cid)

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}

	c, err := te.ingester.Sync(t.Context(), peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	lcid, err := te.ingester.GetLatestSync(te.pubHost.ID())
	require.NoError(t, err)
	require.Equal(t, chainHead.(cidlink.Link).Cid, lcid, "synced up to %s, should have synced up to %s", c, chainHead.(cidlink.Link).Cid)

	allMhs := typehelpers.AllMultihashesFromAdChain(t, ad, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)
}

func TestSyncWithDepth(t *testing.T) {
	te := setupTestEnv(t, true)

	chainHead := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 1},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 2},
		},
	}.Build(t, te.publisherLinkSys, te.publisherPriv)

	adNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, chainHead, schema.AdvertisementPrototype)
	require.NoError(t, err)
	ad, err := schema.UnwrapAdvertisement(adNode)
	require.NoError(t, err)

	te.publisher.SetRoot(chainHead.(cidlink.Link).Cid)

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}

	c, err := te.ingester.Sync(t.Context(), peerInfo, 1, false, cid.Undef)
	require.NoError(t, err)

	lcid, err := te.ingester.GetLatestSync(te.pubHost.ID())
	require.NoError(t, err)
	require.Equal(t, chainHead.(cidlink.Link).Cid, lcid, "synced up to %s, should have synced up to %s", c, chainHead.(cidlink.Link).Cid)

	allMhs := typehelpers.AllMultihashesFromAdChain(t, ad, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), []multihash.Multihash{allMhs[1]})
	requireNotIndexed(t, te.ingester.indexer, te.pubHost.ID(), []multihash.Multihash{allMhs[0]})
}

func TestSyncWithAdCid(t *testing.T) {
	te := setupTestEnv(t, true)

	chainHead := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 1},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 2},
		},
	}.Build(t, te.publisherLinkSys, te.publisherPriv)

	adNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, chainHead, schema.AdvertisementPrototype)
	require.NoError(t, err)
	ad, err := schema.UnwrapAdvertisement(adNode)
	require.NoError(t, err)

	rootCid := chainHead.(cidlink.Link).Cid
	te.publisher.SetRoot(rootCid)

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}

	c, err := te.ingester.Sync(t.Context(), peerInfo, 0, false, ad.PreviousCid())
	require.NoError(t, err)

	lcid, err := te.ingester.GetLatestSync(te.pubHost.ID())
	require.NoError(t, err)
	require.Equal(t, chainHead.(cidlink.Link).Cid, lcid, "synced up to %s, should have synced up to %s", c, chainHead.(cidlink.Link).Cid)

	allMhs := typehelpers.AllMultihashesFromAdChain(t, ad, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), []multihash.Multihash{allMhs[1]})
	requireNotIndexed(t, te.ingester.indexer, te.pubHost.ID(), []multihash.Multihash{allMhs[0]})
}

func TestFreeze(t *testing.T) {
	te := setupTestEnv(t, true)

	// Check that we sync with an ad chain
	adHead := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 100, Seed: 1},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 2},
		}}.Build(t, te.publisherLinkSys, te.publisherPriv)

	te.publisher.SetRoot(adHead.(cidlink.Link).Cid)
	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}

	_, err := te.ingester.Sync(t.Context(), peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)
	mhs := typehelpers.AllMultihashesFromAdLink(t, adHead, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), mhs)

	require.NoError(t, te.reg.Freeze())
	require.True(t, te.reg.Frozen())

	provs := te.reg.AllProviderInfo()
	require.Equal(t, 1, len(provs))
	prov := provs[0]
	require.Equal(t, te.pubHost.ID(), prov.Publisher)
	require.Equal(t, adHead.(cidlink.Link).Cid, prov.LastAdvertisement)

	prevAdCid := adHead.(cidlink.Link).Cid
	adHead = typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 100, Seed: 11},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 222},
		}}.Build(t, te.publisherLinkSys, te.publisherPriv)

	te.publisher.SetRoot(adHead.(cidlink.Link).Cid)

	ctx := t.Context()
	_, err = te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	provs = te.reg.AllProviderInfo()
	require.Equal(t, 1, len(provs))
	prov = provs[0]
	require.Equal(t, te.pubHost.ID(), prov.Publisher)
	require.Equal(t, prevAdCid, prov.FrozenAt)
	require.Equal(t, adHead.(cidlink.Link).Cid, prov.LastAdvertisement)

	// Check that none of the post-freeze multihashes were ingested.
	mhs = typehelpers.AllMultihashesFromAdLink(t, adHead, te.publisherLinkSys)
	for x := range mhs {
		_, b, _ := te.ingester.indexer.Get(mhs[x])
		require.False(t, b)
	}

	rmAdCid := publishRemovalAd(t, te.publisher, te.publisherLinkSys, false, te.pubHost.ID(), te.publisherPriv)
	_, err = te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	// Check that last advertisement matches last removal.
	provs = te.reg.AllProviderInfo()
	require.Equal(t, 1, len(provs))
	prov = provs[0]
	require.Equal(t, rmAdCid, prov.LastAdvertisement)
}

type coreWrap struct {
	indexer.Interface
	mhs []multihash.Multihash
}

func (c *coreWrap) Put(value indexer.Value, mhs ...multihash.Multihash) error {
	c.mhs = append(c.mhs, mhs...)
	return c.Interface.Put(value, mhs...)
}

func TestRmWithNoEntries(t *testing.T) {
	te := setupTestEnv(t, true)
	cw := &coreWrap{
		Interface: te.ingester.indexer,
	}
	te.ingester.indexer = cw

	chainHead := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 1},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 2},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 3},
		},
		AddRmWithNoEntries: true,
	}.Build(t, te.publisherLinkSys, te.publisherPriv)

	adNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, chainHead, schema.AdvertisementPrototype)
	require.NoError(t, err)
	ad, err := schema.UnwrapAdvertisement(adNode)
	require.NoError(t, err)

	require.NotNil(t, ad.PreviousID)
	prevAdNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, ad.PreviousID, schema.AdvertisementPrototype)
	require.NoError(t, err)
	prevAd, err := schema.UnwrapAdvertisement(prevAdNode)
	require.NoError(t, err)

	te.publisher.SetRoot(chainHead.(cidlink.Link).Cid)

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}
	ctx := t.Context()
	_, err = te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)
	var lcid cid.Cid
	require.Eventually(t, func() bool {
		lcid, err = te.ingester.GetLatestSync(te.pubHost.ID())
		require.NoError(t, err)
		return chainHead.(cidlink.Link).Cid == lcid
	}, testRetryTimeout, testRetryInterval, "Expected %s but got %s", chainHead, lcid)

	allMhs := typehelpers.AllMultihashesFromAdChain(t, prevAd, te.publisherLinkSys)

	first := allMhs[0]

	// Remove the mhs from the first ad (since the last add removed this from the indexer)
	allMhs = allMhs[1:]
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)

	// Check that first multihash was never ingested in the first place,
	// indicating it was skipped.
	var found bool
	for _, mh := range cw.mhs {
		if bytes.Equal(mh, first) {
			found = true
		}
	}
	require.False(t, found)
}

func TestSync(t *testing.T) {
	srcStore := dssync.MutexWrap(datastore.NewMapDatastore())
	h := dstest.MkTestHost(t)
	pubHost := dstest.MkTestHost(t)
	i, _ := mkIngest(t, h)
	pub, lsys := mkMockPublisher(t, pubHost, h, srcStore)
	connectHosts(t, h, pubHost)

	c1, mhs, providerID, privKey := publishRandomIndexAndAdv(t, pub, lsys, false, nil, cid.Undef)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	// The explicit sync will happen concurrently with the sycn triggered by
	// the published advertisement. These will be serialized in the dagsync
	// handler for the provider.
	peerInfo := peer.AddrInfo{
		ID:    pub.ID(),
		Addrs: pub.Addrs(),
	}
	endCid, err := i.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	// We receive the CID that we synced.
	require.Equal(t, c1, endCid)
	// Check that subscriber recorded latest sync.
	lnk := i.sub.GetLatestSync(pubHost.ID())
	lcid := lnk.(cidlink.Link).Cid
	require.Equal(t, lcid, c1)
	// Check that latest sync recorded in datastore
	require.Eventually(t, func() bool {
		lcid, err = i.GetLatestSync(pubHost.ID())
		require.NoError(t, err)
		return c1.Equals(lcid)
	}, testRetryTimeout, testRetryInterval, "Expected %s but got %s", c1, lcid)

	// Checking providerID, since that was what was put in the advertisement, not pubhost.ID()
	requireIndexedEventually(t, i.indexer, providerID, mhs)

	// Test that we finish this sync even if we're already at the latest
	_, err = i.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	fmt.Println("Testing final resync")
	// Test that we finish this sync even if we have a limit
	_, err = i.Sync(ctx, peerInfo, 1, true, cid.Undef)
	require.NoError(t, err)

	publishRemovalAd(t, pub, lsys, false, providerID, privKey)
	_, err = i.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)
}

func TestSyncInternalError(t *testing.T) {
	srcStore := dssync.MutexWrap(datastore.NewMapDatastore())
	h := dstest.MkTestHost(t)
	pubHost := dstest.MkTestHost(t)
	ing, reg := mkIngest(t, h)
	pub, lsys := mkMockPublisher(t, pubHost, h, srcStore)
	connectHosts(t, h, pubHost)

	_, _, providerID, _ := publishRandomIndexAndAdv(t, pub, lsys, false, nil, cid.Undef)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	errVS := newErrorValueStore()
	ing.indexer = engine.New(errVS)

	// The explicit sync will happen concurrently with the sycn triggered by
	// the published advertisement. These will be serialized in the dagsync
	// handler for the provider.
	peerInfo := peer.AddrInfo{
		ID:    pub.ID(),
		Addrs: pub.Addrs(),
	}
	_, err := ing.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.Error(t, err)
	require.ErrorIs(t, err, errInternal)
	require.ErrorContains(t, err, errVS.err.Error())
	t.Log("Sync error:", err)

	// The failed chain is not kept as the subscriber's stop node, so the next
	// sync fetches the ad again.
	require.Eventually(t, func() bool {
		return ing.sub.GetLatestSync(pubHost.ID()) == nil
	}, 5*time.Second, 10*time.Millisecond)
	latest, err := ing.GetLatestSync(pubHost.ID())
	require.NoError(t, err)
	require.Equal(t, cid.Undef, latest)

	provs := reg.AllProviderInfo()
	require.NotZero(t, len(provs))
	p := provs[0]
	require.Equal(t, providerID, p.AddrInfo.ID)
	require.Contains(t, p.LastError, errInternal.Error())
	require.NotContains(t, p.LastError, errVS.err.Error())
	t.Log("Last Error:", p.LastError)
}

func testSyncWithExtendedProviders(t *testing.T,
	testFunc func(crypto.PrivKey, crypto.PubKey, peer.ID, *registry.Registry, linking.LinkSystem, host.Host, *Ingester, dagsync.Publisher)) {
	privKey, pubKey, err := p2ptest.RandTestKeyPair(crypto.Ed25519, 256)
	require.NoError(t, err)

	providerID, err := peer.IDFromPublicKey(pubKey)
	require.NoError(t, err)

	srcStore := dssync.MutexWrap(datastore.NewMapDatastore())
	h := dstest.MkTestHost(t)
	pubHost := dstest.MkTestHost(t)
	ingester, reg := mkIngest(t, h)
	pub, lsys := mkMockPublisher(t, pubHost, h, srcStore)
	connectHosts(t, h, pubHost)

	testFunc(privKey, pubKey, providerID, reg, lsys, pubHost, ingester, pub)
}

func TestSyncWithContextualExtendedProviders(t *testing.T) {
	testSyncWithExtendedProviders(t, func(privKey crypto.PrivKey,
		pubKey crypto.PubKey,
		providerID peer.ID,
		reg *registry.Registry,
		lsys linking.LinkSystem,
		pubHost host.Host,
		ingester *Ingester, pub dagsync.Publisher) {

		adv1, _, mhs1 := publishAdvWithExtendedProviders(t, providerID, privKey, pubKey, pub, lsys, cid.Undef, "test-context-id", nil, false)

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		syncIngester(t, ctx, ingester, providerID, pubHost, mhs1)

		pInfo, _ := reg.ProviderInfo(providerID)
		extendedProviders := pInfo.ExtendedProviders
		require.NotNil(t, extendedProviders)
		require.Equal(t, 0, len(extendedProviders.Providers))
		require.Equal(t, 1, len(extendedProviders.ContextualProviders))
		verifyContextualProviders(t, extendedProviders, adv1, reg)
	})
}

func TestSyncWithChainLevelExtendedProviders(t *testing.T) {
	testSyncWithExtendedProviders(t, func(privKey crypto.PrivKey,
		pubKey crypto.PubKey,
		providerID peer.ID,
		reg *registry.Registry,
		lsys linking.LinkSystem,
		pubHost host.Host,
		ingester *Ingester, pub dagsync.Publisher) {

		adv1, _, mhs1 := publishAdvWithExtendedProviders(t, providerID, privKey, pubKey, pub, lsys, cid.Undef, "", nil, false)

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		syncIngester(t, ctx, ingester, providerID, pubHost, mhs1)

		pInfo, _ := reg.ProviderInfo(providerID)
		extendedProviders := pInfo.ExtendedProviders
		require.NotNil(t, extendedProviders)
		require.Equal(t, len(extendedProviders.Providers), len(extendedProviders.Providers))
		require.Equal(t, 0, len(extendedProviders.ContextualProviders))
		verifyChainLevelProviders(t, extendedProviders, adv1, reg)
	})
}

func TestSyncExtendedProvidersShouldBeOverridednOnEachAd(t *testing.T) {
	testSyncWithExtendedProviders(t, func(privKey crypto.PrivKey,
		pubKey crypto.PubKey,
		providerID peer.ID,
		reg *registry.Registry,
		lsys linking.LinkSystem,
		pubHost host.Host,
		ingester *Ingester, pub dagsync.Publisher) {

		_, ad1Cid, mhs1 := publishAdvWithExtendedProviders(t, providerID, privKey, pubKey, pub, lsys, cid.Undef, "test-context-id", nil, false)
		adv2, _, mhs2 := publishAdvWithExtendedProviders(t, providerID, privKey, pubKey, pub, lsys, ad1Cid, "", nil, false)

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		syncIngester(t, ctx, ingester, providerID, pubHost, mhs1, mhs2)

		// there should be no extended providers from ad1, only from ad2
		pInfo, _ := reg.ProviderInfo(providerID)
		extendedProviders := pInfo.ExtendedProviders
		require.NotNil(t, extendedProviders)
		require.Equal(t, len(extendedProviders.Providers), len(extendedProviders.Providers))
		require.Equal(t, 0, len(extendedProviders.ContextualProviders))
		verifyChainLevelProviders(t, extendedProviders, adv2, reg)
	})
}

func TestSyncSupplyEmpyExtendedProvidersActsAsRemove(t *testing.T) {
	testSyncWithExtendedProviders(t, func(privKey crypto.PrivKey,
		pubKey crypto.PubKey,
		providerID peer.ID,
		reg *registry.Registry,
		lsys linking.LinkSystem,
		pubHost host.Host,
		ingester *Ingester, pub dagsync.Publisher) {

		_, ad1Cid, mhs1 := publishAdvWithExtendedProviders(t, providerID, privKey, pubKey, pub, lsys, cid.Undef, "test-context-id", nil, false)
		_, _, mhs2 := publishAdWithEmptyExtendedProviders(t, providerID, privKey, pubKey, pub, lsys, ad1Cid, "", nil)

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		syncIngester(t, ctx, ingester, providerID, pubHost, mhs1, mhs2)

		// there should be no extended providers
		pInfo, _ := reg.ProviderInfo(providerID)
		extendedProviders := pInfo.ExtendedProviders
		require.Nil(t, extendedProviders)
	})
}

func TestSyncNilExtendedProvidersDontOverrideTheExistingOnes(t *testing.T) {
	testSyncWithExtendedProviders(t, func(privKey crypto.PrivKey,
		pubKey crypto.PubKey,
		providerID peer.ID,
		reg *registry.Registry,
		lsys linking.LinkSystem,
		pubHost host.Host,
		ingester *Ingester, pub dagsync.Publisher) {

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		ad1, ad1Cid, mhs1 := publishAdvWithExtendedProviders(t, providerID, privKey, pubKey, pub, lsys, cid.Undef, "", nil, false)
		syncIngester(t, ctx, ingester, providerID, pubHost, mhs1)
		_, mhs2, pID, _ := publishRandomIndexAndAdv(t, pub, lsys, false, nil, ad1Cid)
		syncIngester(t, ctx, ingester, pID, pubHost, mhs2)

		// there should be no extended providers
		pInfo, _ := reg.ProviderInfo(providerID)
		extendedProviders := pInfo.ExtendedProviders
		require.NotNil(t, extendedProviders)
		require.Equal(t, len(ad1.ExtendedProvider.Providers), len(extendedProviders.Providers))
		require.Equal(t, 0, len(extendedProviders.ContextualProviders))
	})
}

func syncIngester(t *testing.T, ctx context.Context, ingester *Ingester, providerID peer.ID, pubHost host.Host, mhs ...[]multihash.Multihash) {
	t.Helper()
	peerInfo := peer.AddrInfo{
		ID:    pubHost.ID(),
		Addrs: pubHost.Addrs(),
	}
	_, err := ingester.Sync(ctx, peerInfo, -1, false, cid.Undef)
	require.NoError(t, err)
	for _, mms := range mhs {
		requireIndexedEventually(t, ingester.indexer, providerID, mms)
	}
}

func verifyContextualProviders(t *testing.T, extendedProviders *registry.ExtendedProviders, adv *schema.Advertisement, reg *registry.Registry) {
	t.Helper()
	contextualProviders := extendedProviders.ContextualProviders[string(adv.ContextID)]
	require.NotNil(t, contextualProviders)
	require.Equal(t, adv.ContextID, contextualProviders.ContextID)
	require.Equal(t, adv.ExtendedProvider.Override, contextualProviders.Override)
	require.Equal(t, len(adv.ExtendedProvider.Providers), len(contextualProviders.Providers))

	contextualProviderByID := map[peer.ID]registry.ExtendedProviderInfo{}
	for _, p := range contextualProviders.Providers {
		contextualProviderByID[p.PeerID] = p
	}

	providerID, err := peer.Decode(adv.Provider)
	require.NoError(t, err)

	verifyExtendedProviders(t, providerID, contextualProviderByID, adv.ExtendedProvider.Providers, reg)
}

func verifyChainLevelProviders(t *testing.T, extendedProviders *registry.ExtendedProviders, adv *schema.Advertisement, reg *registry.Registry) {
	t.Helper()
	providerID, err := peer.Decode(adv.Provider)
	require.NoError(t, err)

	chainLevelProviderByID := map[peer.ID]registry.ExtendedProviderInfo{}
	for _, p := range extendedProviders.Providers {
		chainLevelProviderByID[p.PeerID] = p
	}
	verifyExtendedProviders(t, providerID, chainLevelProviderByID, adv.ExtendedProvider.Providers, reg)
}

func verifyExtendedProviders(t *testing.T, adProviderID peer.ID, providerInfosMap map[peer.ID]registry.ExtendedProviderInfo, adExtendedProviders []schema.Provider, reg *registry.Registry) {
	t.Helper()
	for _, ep := range adExtendedProviders {
		peerID, err := peer.Decode(ep.ID)
		require.NoError(t, err)

		epInfo := providerInfosMap[peerID]
		require.NotNil(t, epInfo)

		require.Equal(t, peerID, epInfo.PeerID)
		addr := epInfo.Addrs[0].String()
		fmt.Println(addr)
		maddrs, err := mautil.StringsToMultiaddrs(ep.Addresses)
		require.NoError(t, err)
		require.Equal(t, maddrs, epInfo.Addrs)
		require.Equal(t, ep.Metadata, epInfo.Metadata)
	}
}

func TestSyncTooLargeMetadata(t *testing.T) {
	srcStore := dssync.MutexWrap(datastore.NewMapDatastore())
	h := dstest.MkTestHost(t)
	pubHost := dstest.MkTestHost(t)
	i, _ := mkIngest(t, h)
	pub, lsys := mkMockPublisher(t, pubHost, h, srcStore)
	connectHosts(t, h, pubHost)

	metadata := make([]byte, schema.MaxMetadataLen*2)
	copy(metadata, []byte("too-long"))

	publishRandomIndexAndAdv(t, pub, lsys, false, metadata, cid.Undef)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// The explicit sync will happen concurrently with the sycn triggered by
	// the published advertisement. These will be serialized in the dagsync
	// handler for the provider.
	peerInfo := peer.AddrInfo{
		ID:    pub.ID(),
		Addrs: pub.Addrs(),
	}
	endCid, err := i.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.ErrorContains(t, err, errBadAdvert.Error())

	// We receive the CID that we synced.
	require.Equal(t, cid.Undef, endCid)
	lcid := cid.Undef

	// Check that subscriber recorded latest sync.
	lnk := i.sub.GetLatestSync(pubHost.ID())
	if lnk != nil {
		lcid = lnk.(cidlink.Link).Cid
	}
	require.Equal(t, cid.Undef, lcid)
}

func TestSyncSkipNoMetadata(t *testing.T) {
	srcStore := dssync.MutexWrap(datastore.NewMapDatastore())
	h := dstest.MkTestHost(t)
	pubHost := dstest.MkTestHost(t)
	i, reg := mkIngest(t, h)
	pub, lsys := mkMockPublisher(t, pubHost, h, srcStore)
	connectHosts(t, h, pubHost)

	// Test ad that has no entries and no metadata.
	adCid, _, providerID, _ := publishRandomIndexAndAdvWithEntriesChunkCount(t, pub, lsys, false, 0, []byte{}, cid.Undef)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	peerInfo := peer.AddrInfo{
		ID:    pub.ID(),
		Addrs: pub.Addrs(),
	}
	endCid, err := i.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	// We receive the CID that we synced.
	require.Equal(t, adCid, endCid)
	lcid := cid.Undef

	// Check that subscriber recorded latest sync.
	lnk := i.sub.GetLatestSync(pubHost.ID())
	if lnk != nil {
		lcid = lnk.(cidlink.Link).Cid
	}
	require.Equal(t, adCid, lcid)

	pInfo, found := reg.ProviderInfo(providerID)
	require.True(t, found)
	require.Equal(t, adCid, pInfo.LastAdvertisement)

	// Test ad that has entries and no metadata.
	adCid, _, providerID, _ = publishRandomIndexAndAdvWithEntriesChunkCount(t, pub, lsys, false, 10, []byte{}, cid.Undef)
	endCid, err = i.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)
	require.Equal(t, adCid, endCid)

	// Even though the ad was malformed, processing it completed and indexer
	// can continue processing later ads in the chain. Check that the ad was
	// processed.
	pInfo, found = reg.ProviderInfo(providerID)
	require.True(t, found)
	require.Equal(t, adCid, pInfo.LastAdvertisement)
}

func TestPermanentErrorRoutesToSkippedMarker(t *testing.T) {
	srcStore := dssync.MutexWrap(datastore.NewMapDatastore())
	h := dstest.MkTestHost(t)
	pubHost := dstest.MkTestHost(t)
	i, reg := mkIngest(t, h)
	pub, lsys := mkMockPublisher(t, pubHost, h, srcStore)
	connectHosts(t, h, pubHost)

	// Publish an ad with entries but no metadata (permanent error — malformed).
	adCid, _, providerID, _ := publishRandomIndexAndAdvWithEntriesChunkCount(t, pub, lsys, false, 10, []byte{}, cid.Undef)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	peerInfo := peer.AddrInfo{
		ID:    pub.ID(),
		Addrs: pub.Addrs(),
	}
	endCid, err := i.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)
	require.Equal(t, adCid, endCid)

	// Verify the ad was marked as skipped with marker byte 3.
	state, err := i.GetAdState(t.Context(), adCid)
	require.NoError(t, err)
	require.True(t, state.Known)
	require.True(t, state.Processed)
	require.True(t, state.Skipped)
	require.Contains(t, state.SkipReason, "malformedErr")
	require.False(t, state.Indexed())

	// Verify adAlreadyProcessed treats it as done (won't reprocess).
	apState, err := i.adAlreadyProcessed(t.Context(), adCid)
	require.NoError(t, err)
	require.True(t, apState.Known)
	require.True(t, apState.Processed)
	require.True(t, apState.Skipped)

	// Verify provider info still updated.
	pInfo, found := reg.ProviderInfo(providerID)
	require.True(t, found)
	require.Equal(t, adCid, pInfo.LastAdvertisement)
}

func TestReSyncWithDepth(t *testing.T) {
	te := setupTestEnv(t, false)
	adHead := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 1},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 2},
		},
	}.Build(t, te.publisherLinkSys, te.publisherPriv)

	te.publisher.SetRoot(adHead.(cidlink.Link).Cid)
	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}
	_, err := te.ingester.Sync(t.Context(), peerInfo, 1, false, cid.Undef)
	require.NoError(t, err)
	allMHs := typehelpers.AllMultihashesFromAdLink(t, adHead, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMHs[1:])
	requireNotIndexed(t, te.ingester.indexer, te.pubHost.ID(), allMHs[0:1])

	// When not resync, check that nothing beyond the latest is synced.
	_, err = te.ingester.Sync(t.Context(), peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMHs[1:])
	requireNotIndexed(t, te.ingester.indexer, te.pubHost.ID(), allMHs[0:1])

	// When resync with greater depth, check that everything in synced.
	_, err = te.ingester.Sync(t.Context(), peerInfo, 0, true, cid.Undef)
	require.NoError(t, err)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMHs)
}

func TestSkipEarlierAdsIfAlreadyProcessedLaterAd(t *testing.T) {
	te := setupTestEnv(t, false)
	adHead := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 1},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 2},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 3},
		},
	}.Build(t, te.publisherLinkSys, te.publisherPriv)
	allAdLinks := typehelpers.AllAdLinks(t, adHead, te.publisherLinkSys)
	aLink := allAdLinks[0]
	bLink := allAdLinks[1]
	cLink := allAdLinks[2]
	allMHs := typehelpers.AllMultihashesFromAdLink(t, adHead, te.publisherLinkSys)
	ctx := t.Context()
	te.publisher.SetRoot(bLink.(cidlink.Link).Cid)
	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}
	_, err := te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMHs[0:2])
	requireNotIndexed(t, te.ingester.indexer, te.pubHost.ID(), allMHs[2:])

	err = te.ingester.sub.SetLatestSync(te.pubHost.ID(), aLink.(cidlink.Link).Cid)
	require.NoError(t, err)
	te.publisher.SetRoot(cLink.(cidlink.Link).Cid)
	_, err = te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMHs)
}

func TestSegmentedSyncStopsAtProcessedAdOnSplitChain(t *testing.T) {
	// Two chains share a common prefix:
	//   a <- b <- c <- d   (synced first, all processed, latest = d)
	//   a <- b <- c <- e   (announced second)
	//
	// When e is announced, scanning walks e -> c. Since c is already
	// processed, the scan should stop there and not continue into b.
	// We block reads of b to detect if scanning goes too far.
	blockableLsysOpt, blockedReads, hitBlockedRead := blockableLinkSys(nil)
	te := setupTestEnv(t, true, blockableLsysOpt)

	adHead := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 1},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 2},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 3},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 4},
		},
	}.Build(t, te.publisherLinkSys, te.publisherPriv)
	allAdLinks := typehelpers.AllAdLinks(t, adHead, te.publisherLinkSys)
	bCid := allAdLinks[1].(cidlink.Link).Cid
	cLink := allAdLinks[2]
	dCid := allAdLinks[3].(cidlink.Link).Cid
	chainMHs := typehelpers.AllMultihashesFromAdLink(t, adHead, te.publisherLinkSys)

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}
	ctx := t.Context()

	// Sync the full chain a <- b <- c <- d; all four ads become processed.
	te.publisher.SetRoot(dCid)
	_, err := te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), chainMHs)

	// Build ad e with PreviousID = c, creating a fork off the same prefix.
	entriesLink, eMHs := newRandomLinkedList(t, te.publisherLinkSys, 1)
	providerID := te.pubHost.ID()
	adE := schema.Advertisement{
		Provider:   providerID.String(),
		Addresses:  []string{"/ip4/127.0.0.1/tcp/9999"},
		Entries:    entriesLink,
		ContextID:  []byte("test-context-id-e"),
		Metadata:   []byte("test-metadata"),
		PreviousID: cLink,
	}
	require.NoError(t, adE.Sign(te.publisherPriv))
	node, err := adE.ToNode()
	require.NoError(t, err)
	eLnk, err := te.publisherLinkSys.Store(ipld.LinkContext{}, schema.Linkproto, node)
	require.NoError(t, err)
	eCid := eLnk.(cidlink.Link).Cid

	// Block reads of b. If scanning continues past c into b, the sync
	// will hang on the blocked read, causing a timeout.
	blockedReads.add(bCid)

	var (
		hitsMu sync.Mutex
		hits   []cid.Cid
		wg     sync.WaitGroup
		done   = make(chan struct{})
	)
	wg.Go(func() {
		for {
			select {
			case hit := <-hitBlockedRead:
				hitsMu.Lock()
				hits = append(hits, hit)
				hitsMu.Unlock()
			case <-done:
				return
			}
		}
	})

	// Announce e. Scanning: e (new) -> c (already processed, stop).
	te.publisher.SetRoot(eCid)
	_, err = te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), eMHs)

	close(done)
	wg.Wait()

	for _, hit := range hits {
		if hit.Equals(bCid) {
			t.Fatalf("scanning reached ad %s beyond the processed boundary", bCid)
		}
	}
}

func TestRecursionDepthLimitsEntriesSync(t *testing.T) {
	const entriesDepth = 10

	srcStore := dssync.MutexWrap(datastore.NewMapDatastore())
	h := dstest.MkTestHost(t)
	pubHost := dstest.MkTestHost(t)

	// make ingester with much smaller entries depth limit.
	ingCfg := defaultTestIngestConfig
	ingCfg.EntriesDepthLimit = entriesDepth
	ing, _ := mkIngestWithConfig(t, h, ingCfg)
	pub, lsys := mkMockPublisher(t, pubHost, h, srcStore)
	connectHosts(t, h, pubHost)

	totalChunkCount := entriesDepth * 2

	adCid, _, providerID, _ := publishRandomIndexAndAdvWithEntriesChunkCount(t, pub, lsys, false, totalChunkCount, nil, cid.Undef)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	peerInfo := peer.AddrInfo{
		ID:    pub.ID(),
		Addrs: pub.Addrs(),
	}
	endCid, err := ing.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	// We receive the CID that we synced.
	require.Equal(t, adCid, endCid)
	// Check that subscriber recorded latest sync.
	lnk := ing.sub.GetLatestSync(pubHost.ID())
	lcid := lnk.(cidlink.Link).Cid
	require.Equal(t, lcid, adCid)
	// Check that latest sync recorded in datastore
	adNode, err := lsys.Load(linking.LinkContext{}, lnk, schema.AdvertisementPrototype)
	require.NoError(t, err)
	ad, err := schema.UnwrapAdvertisement(adNode)
	require.NoError(t, err)

	mhs := typehelpers.AllMultihashesFromAdChainDepth(t, ad, lsys, entriesDepth)
	requireIndexedEventually(t, ing.indexer, providerID, mhs)

	lcid, err = ing.GetLatestSync(pubHost.ID())
	for err == nil && lcid == cid.Undef {
		// May not have marked ad as processed yet, retry.
		time.Sleep(time.Second)
		require.NoError(t, ctx.Err(), "sync timeout")
		lcid, err = ing.GetLatestSync(pubHost.ID())
	}

	require.NoError(t, err)
	require.Equal(t, adCid, lcid)

	entriesCid := getAdEntriesCid(t, srcStore, adCid)
	nextChunkCid := entriesCid
	for i := range totalChunkCount {
		mhs, nextChunkCid = decodeEntriesChunk(t, srcStore, nextChunkCid)
		// If chunk depth is within limit
		// Note that 1 is added to the entries depth because the entries sync process peaks the
		// first node in order to detect the type of entries, i.e. HAMT vs EntryChunk chain.
		// Therefore, the max entries traversal depth is 1 plus the configured max.
		if i < entriesDepth+1 {
			// Assert chunk multihashes are indexed
			requireIndexedEventually(t, ing.indexer, providerID, mhs)
		} else {
			// Otherwise, assert chunk multihashes are not indexed.
			requireNotIndexed(t, ing.indexer, providerID, mhs)
		}
	}

	// Assert no more chunks are left.
	require.Equal(t, cid.Undef, nextChunkCid)
}

func requireNotIndexed(t *testing.T, ix indexer.Interface, p peer.ID, mhs []multihash.Multihash, msgAndArgs ...any) {
	t.Helper()
	for _, mh := range mhs {
		vs, exists, err := ix.Get(mh)
		require.NoError(t, err, "failed to get index for mh to check whether it is indexed")
		if exists {
			for _, v := range vs {
				require.NotEqual(t, p.String(), v.ProviderID.String(), msgAndArgs...)
			}
		}
	}
}

func getAdEntriesCid(t *testing.T, store datastore.Batching, ad cid.Cid) cid.Cid {
	ctx := t.Context()
	val, err := store.Get(ctx, datastore.NewKey(ad.String()))
	require.NoError(t, err)
	nad, err := decodeIPLDNode(ad.Prefix().Codec, bytes.NewBuffer(val), schema.AdvertisementPrototype)
	require.NoError(t, err)
	adv, err := schema.UnwrapAdvertisement(nad)
	require.NoError(t, err)
	return adv.Entries.(cidlink.Link).Cid
}

func decodeEntriesChunk(t *testing.T, store datastore.Batching, c cid.Cid) ([]multihash.Multihash, cid.Cid) {
	ctx := t.Context()
	val, err := store.Get(ctx, datastore.NewKey(c.String()))
	require.NoError(t, err)
	nentries, err := decodeIPLDNode(c.Prefix().Codec, bytes.NewBuffer(val), schema.EntryChunkPrototype)
	require.NoError(t, err)

	ec, err := schema.UnwrapEntryChunk(nentries)
	require.NoError(t, err)

	if ec.Next == nil {
		return ec.Entries, cid.Undef
	}

	return ec.Entries, ec.Next.(cidlink.Link).Cid
}

func TestMultiplePublishers(t *testing.T) {
	srcStore1 := dssync.MutexWrap(datastore.NewMapDatastore())
	srcStore2 := dssync.MutexWrap(datastore.NewMapDatastore())
	h := dstest.MkTestHost(t)
	pubHost1, pubHost1Priv := dstest.MkTestHostPK(t)
	pubHost2, pubHost2Priv := dstest.MkTestHostPK(t)

	i, _ := mkIngest(t, h)
	pub1, lsys1 := mkMockPublisher(t, pubHost1, h, srcStore1)
	pub2, lsys2 := mkMockPublisher(t, pubHost2, h, srcStore2)

	// connect both providers
	connectHosts(t, h, pubHost1)
	connectHosts(t, h, pubHost2)

	ctx := t.Context()

	// Test with two random advertisement publications for each of them.
	headAd1 := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 100, Seed: 1},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 2},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 100, Seed: 3},
		}}.Build(t, lsys1, pubHost1Priv)
	headAd1Cid := headAd1.(cidlink.Link).Cid

	pub1.SetRoot(headAd1Cid)
	mhs := typehelpers.AllMultihashesFromAdLink(t, headAd1, lsys1)
	peerInfo1 := peer.AddrInfo{
		ID:    pub1.ID(),
		Addrs: pub1.Addrs(),
	}
	gotC1, err := i.Sync(ctx, peerInfo1, 0, false, cid.Undef)
	require.NoError(t, err)
	require.Equal(t, headAd1Cid, gotC1, "expected latest synced cid to match head of ad chain")

	requireIndexedEventually(t, i.indexer, pubHost1.ID(), mhs)

	headAd2 := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 1},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 100, Seed: 2},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 10, Seed: 3},
		}}.Build(t, lsys2, pubHost2Priv)
	headAd2Cid := headAd2.(cidlink.Link).Cid

	pub2.SetRoot(headAd2Cid)
	mhs = typehelpers.AllMultihashesFromAdLink(t, headAd2, lsys2)

	peerInfo2 := peer.AddrInfo{
		ID:    pub2.ID(),
		Addrs: pub2.Addrs(),
	}
	gotC2, err := i.Sync(ctx, peerInfo2, 0, false, cid.Undef)
	require.NoError(t, err)
	require.Equal(t, headAd2Cid, gotC2, "expected latest synced cid to match head of ad chain")

	requireIndexedEventually(t, i.indexer, pubHost2.ID(), mhs)

	// Assert that the latest processed ad cid eventually matches the expected cid.
	require.Eventually(t, func() bool {
		gotLatestSync, err := i.GetLatestSync(pubHost1.ID())
		require.NoError(t, err)
		return headAd1Cid.Equals(gotLatestSync)
	}, testRetryTimeout, testRetryInterval, "Expected latest processed ad cid to be headAd1 for publisher 1.")
	require.Eventually(t, func() bool {
		gotLatestSync, err := i.GetLatestSync(pubHost2.ID())
		require.NoError(t, err)
		return headAd2Cid.Equals(gotLatestSync)
	}, testRetryTimeout, testRetryInterval, "Expected latest processed ad cid to be headAd2 for publisher 2.")

	// Assert that getting the latest synced from dagsync publisher matches the
	// latest processed.
	gotLink1 := i.sub.GetLatestSync(pubHost1.ID())
	require.Equal(t, gotLink1, headAd1)
	gotLink2 := i.sub.GetLatestSync(pubHost2.ID())
	require.Equal(t, gotLink2, headAd2)
}

func TestSyncGateBlocksConcurrentSyncForSamePublisher(t *testing.T) {
	t.Parallel()

	// Enable a CAR read mirror backed by an empty directory. The mirror read is
	// attempted at the very start of processing every ad, before any entries
	// are fetched from the publisher, and crucially while no dagsync sync mutex
	// is held. Every read misses (the directory is empty) and processing simply
	// falls back to the publisher as usual, so the empty mirror only serves as
	// a deterministic, mutex-free place to stall the worker.
	mirrorDir := t.TempDir()
	cfg := defaultTestIngestConfig
	cfg.AdvertisementMirror.MainMode = config.MainModeRead
	cfg.AdvertisementMirror.Main.Type = "local"
	cfg.AdvertisementMirror.Main.Local.BasePath = mirrorDir

	te := setupTestEnv(t, true, func(o *testEnvOpts) {
		o.ingestConfig = &cfg
	})

	// 4-ad chain: A (tail), B, C, D (head).
	headLink := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 1},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 2},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 3},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 4},
		}}.Build(t, te.publisherLinkSys, te.publisherPriv)
	headCid := headLink.(cidlink.Link).Cid
	ads := typehelpers.AllAdLinks(t, headLink, te.publisherLinkSys)
	mhs := typehelpers.AllMultihashesFromAdLink(t, headLink, te.publisherLinkSys)
	pubAddrInfo := te.pubHost.Peerstore().PeerInfo(te.pubHost.ID())

	adBCid := ads[1].(cidlink.Link).Cid
	adCCid := ads[2].(cidlink.Link).Cid
	adDCid := ads[3].(cidlink.Link).Cid

	te.publisher.SetRoot(headCid)

	// Stall processing of ad C at the (mutex-free) mirror read: A and B are
	// processed normally, then C blocks inside CarReader.Read before any of its
	// entries are fetched or indexed. releaseC is closed on cleanup as well, so
	// a failing assertion cannot leave the ingest worker blocked forever.
	releaseC := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseC) })
	t.Cleanup(release)

	mirrorFS, err := filestore.NewLocal(mirrorDir)
	require.NoError(t, err)
	blockPath := te.ingester.mirror.mainCarReader.CarPath(adCCid)
	blockingFS := &blockingMirrorFilestore{
		Interface:           mirrorFS,
		blockerReadPath:     blockPath,
		releaseReadBlockade: releaseC,
	}
	blockingReader, err := carstore.NewReader(blockingFS)
	require.NoError(t, err)
	te.ingester.mirror.mainCarReader = blockingReader

	// Notify the ingester to sync through ad C.
	err = te.ingester.Announce(t.Context(), adCCid, pubAddrInfo)
	require.NoError(t, err)

	// Wait until processing reaches C; A and B are now indexed, C is not.
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), mhs[:2])
	requireNotIndexed(t, te.ingester.indexer, te.pubHost.ID(), mhs[2:])
	require.EqualValues(t, 1, te.ingester.workersActive.Load())

	gotProcessed, err := te.ingester.GetLatestSync(te.pubHost.ID())
	require.NoError(t, err)
	require.Equal(t, adBCid, gotProcessed, "expected B to be the last processed ad")

	// syncInProgress must contain information about the sync in progress,
	// no new cid enqueued.
	require.Contains(t, te.ingester.syncInProgress, te.pubHost.ID())
	require.Nil(t, te.ingester.syncInProgress[te.pubHost.ID()])

	// While still processing C, start a second ad-chain sync (for head ad D)
	// directly via SyncAdChain. Each ad-chain sync method is independently
	// protected against simultaneous runs of itself, so only the sync gate can
	// keep this concurrent sync from completing a scan and enqueueing a
	// SyncFinished event for D while C is still being processed.
	peerInfo := peer.AddrInfo{ID: te.publisher.ID(), Addrs: te.publisher.Addrs()}
	syncDDone := make(chan error, 1)
	go func() {
		_, err := te.ingester.sub.SyncAdChain(t.Context(), peerInfo)
		syncDDone <- err
	}()

	require.Never(t, func() bool {
		te.ingester.syncInProgressMu.Lock()
		defer te.ingester.syncInProgressMu.Unlock()

		event, isProcessing := te.ingester.syncInProgress[te.pubHost.ID()]
		return !isProcessing || event != nil

	}, time.Second, testRetryInterval, "second ad-chain sync must not enqueue a sync event while C is still processing")

	gotProcessed, err = te.ingester.GetLatestSync(te.pubHost.ID())
	require.NoError(t, err)
	require.Equal(t, adBCid, gotProcessed, "D must not be processed before C finishes")

	// Unblock C processing; both ingestion requests should complete.
	release()
	require.NoError(t, <-syncDDone)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), mhs)

	gotProcessed, err = te.ingester.GetLatestSync(te.pubHost.ID())
	require.NoError(t, err)
	require.Equal(t, adDCid, gotProcessed, "expected head ad D to be fully processed")

	require.Eventually(t, func() bool {
		te.ingester.syncInProgressMu.Lock()
		_, found := te.ingester.syncInProgress[te.pubHost.ID()]
		te.ingester.syncInProgressMu.Unlock()
		return !found
	}, testRetryTimeout, testRetryInterval)
}

func TestSyncGateDoesNotBlockDifferentPublisher(t *testing.T) {
	t.Parallel()
	blockableLsysOpt, blockedReads, hitBlockedRead := blockableLinkSys(nil)
	te := setupTestEnv(t, true, blockableLsysOpt)

	// Publisher A: publish a chain and block head-entries processing so that
	// A's sync gate stays held while the worker is stuck.
	headLinkA := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 1},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 2},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 3},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 4},
		}}.Build(t, te.publisherLinkSys, te.publisherPriv)
	headCidA := headLinkA.(cidlink.Link).Cid
	mhsA := typehelpers.AllMultihashesFromAdLink(t, headLinkA, te.publisherLinkSys)

	te.publisher.SetRoot(headCidA)

	headAdA := typehelpers.AdFromLink(t, headLinkA, te.publisherLinkSys)
	blockedReads.add(headAdA.Entries.(cidlink.Link).Cid)

	peerInfoA := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}

	// Start syncing publisher A in the background; it will stall on blocked
	// head entries while holding A's per-publisher gate.
	syncADone := make(chan error, 1)
	go func() {
		_, err := te.ingester.Sync(t.Context(), peerInfoA, 0, false, cid.Undef)
		syncADone <- err
	}()

	require.Eventually(t, func() bool {
		return te.ingester.workersActive.Load() == 1
	}, testRetryTimeout, testRetryInterval, "publisher A should be processing")

	// Set up a second publisher B on a separate host.
	pubHostB, privB := dstest.MkTestHostPK(t)
	t.Cleanup(func() {
		pubHostB.Network().ResourceManager().Close()
	})
	storeB := dssync.MutexWrap(datastore.NewMapDatastore())
	pubB, lsysB := mkMockPublisher(t, pubHostB, te.ingesterHost, storeB)
	connectHosts(t, te.ingesterHost, pubHostB)

	headLinkB := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 5},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 6},
		}}.Build(t, lsysB, privB)
	headCidB := headLinkB.(cidlink.Link).Cid
	mhsB := typehelpers.AllMultihashesFromAdLink(t, headLinkB, lsysB)
	pubB.SetRoot(headCidB)

	peerInfoB := peer.AddrInfo{
		ID:    pubB.ID(),
		Addrs: pubB.Addrs(),
	}

	// While A is still blocked, sync B. The gate is per-publisher, so B should
	// complete immediately on the second ingest worker.
	gotCidB, err := te.ingester.Sync(t.Context(), peerInfoB, 0, false, cid.Undef)
	require.NoError(t, err)
	require.Equal(t, headCidB, gotCidB)
	requireIndexedEventually(t, te.ingester.indexer, pubHostB.ID(), mhsB)

	// Unblock A and verify it finishes processing.
	<-hitBlockedRead
	require.NoError(t, <-syncADone)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), mhsA)
}

func TestAnnounceIsDeferredWhenProcessingAd(t *testing.T) {
	t.Parallel()
	blockableLsysOpt, blockedReads, hitBlockedRead := blockableLinkSys(nil)
	te := setupTestEnv(t, true, blockableLsysOpt)

	headLink := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 1},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 2},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 3},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 4},
		}}.Build(t, te.publisherLinkSys, te.publisherPriv)
	headCid := headLink.(cidlink.Link).Cid
	ads := typehelpers.AllAdLinks(t, headLink, te.publisherLinkSys)
	mhs := typehelpers.AllMultihashesFromAdLink(t, headLink, te.publisherLinkSys)
	pubAddrInfo := te.pubHost.Peerstore().PeerInfo(te.pubHost.ID())

	te.publisher.SetRoot(headCid)

	// Block syncing of head ad entries
	headAd := typehelpers.AdFromLink(t, headLink, te.publisherLinkSys)
	blockedReads.add(headAd.Entries.(cidlink.Link).Cid)

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}

	wait := make(chan cid.Cid, 1)
	go func() {
		syncCid, err := te.ingester.Sync(t.Context(), peerInfo, 0, false, cid.Undef)
		require.NoError(t, err)
		wait <- syncCid
	}()

	// Assert that all multihashes except the head multihash are indexed eventually
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), mhs[:3])
	// Asset that the head ad multihash is not indexed.
	requireNotIndexed(t, te.ingester.indexer, te.pubHost.ID(), mhs[3:])

	require.EqualValues(t, 1, te.ingester.workersActive.Load())

	// Announce an ad CID and assert that call to announce is deferred since
	// we have blocked the processing.
	ad2Cid := ads[2].(cidlink.Link).Cid
	// Blocked in sync handler.
	err := te.ingester.Announce(t.Context(), ad2Cid, pubAddrInfo)
	require.NoError(t, err)
	// Verify sync has not completed.
	require.Eventually(t, func() bool {
		te.ingester.syncInProgressMu.Lock()
		_, found := te.ingester.syncInProgress[pubAddrInfo.ID]
		te.ingester.syncInProgressMu.Unlock()
		return found
	}, testRetryTimeout, testRetryInterval)

	ad3Cid := ads[3].(cidlink.Link).Cid
	// Blocked waiting for previous async ad chain sync.
	err = te.ingester.Announce(t.Context(), ad3Cid, pubAddrInfo)
	require.NoError(t, err)

	// Unblock the processing and assert that everything is indexed.
	<-hitBlockedRead
	require.Equal(t, headCid, <-wait)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), mhs)

	require.Eventually(t, func() bool {
		te.ingester.syncInProgressMu.Lock()
		_, found := te.ingester.syncInProgress[te.pubHost.ID()]
		te.ingester.syncInProgressMu.Unlock()
		return !found
	}, testRetryTimeout, testRetryInterval, "Expected the pending announce to have been processed")
}

func TestAnnounceIsNotDeferredOnNoInProgressIngest(t *testing.T) {
	t.Parallel()
	te := setupTestEnv(t, true)
	headLink := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 10, EntriesPerChunk: 7, Seed: 1},
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 55, Seed: 2},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 4, EntriesPerChunk: 12, Seed: 3},
		}}.Build(t, te.publisherLinkSys, te.publisherPriv)
	headCid := headLink.(cidlink.Link).Cid
	mhs := typehelpers.AllMultihashesFromAdLink(t, headLink, te.publisherLinkSys)
	pubAddrInfo := te.pubHost.Peerstore().PeerInfo(te.pubHost.ID())

	// Announce the head ad CID.
	err := te.ingester.Announce(t.Context(), headCid, pubAddrInfo)
	require.NoError(t, err)

	// Assert that all multihashes in ad chain are indexed eventually, since Announce triggers
	// a background sync and should eventually process the ads.
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), mhs)

	require.Eventually(t, func() bool {
		te.ingester.syncInProgressMu.Lock()
		_, found := te.ingester.syncInProgress[te.pubHost.ID()]
		te.ingester.syncInProgressMu.Unlock()
		return !found
	}, testRetryTimeout, testRetryInterval)

	require.Eventually(t, func() bool {
		return te.ingester.workersActive.Load() == 0
	}, testRetryTimeout, testRetryInterval)
}

func TestAnnounceArrivedJustBeforeEntriesProcessingStartsDoesNotDeadlock(t *testing.T) {
	t.Parallel()
	blockableLsysOpt, blockedReads, hitBlockedRead := blockableLinkSys(nil)
	te := setupTestEnv(t, true, blockableLsysOpt)
	headLink := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 1}, // 0: A <- tail
			typehelpers.RandomHamtEntryBuilder{MultihashCount: 1, Seed: 2},                  // 1: B
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 3}, // 2: C
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 4}, // 3: D <- head
		}}.Build(t, te.publisherLinkSys, te.publisherPriv)
	headCid := headLink.(cidlink.Link).Cid
	ads := typehelpers.AllAdLinks(t, headLink, te.publisherLinkSys)
	mhs := typehelpers.AllMultihashesFromAdLink(t, headLink, te.publisherLinkSys)
	pubAddrInfo := te.pubHost.Peerstore().PeerInfo(te.pubHost.ID())

	// Block Ad C which should block the sync triggered by publisher.SetRoot + announce.Send
	adCCid := ads[2].(cidlink.Link).Cid
	blockedReads.add(adCCid)

	// Publish announce message on publisher side, which should trigger a background sync that
	// gets blocked when attempting to sync ad C.
	p2pSender, err := p2psender.New(te.pubHost, defaultTestIngestConfig.PubSubTopic)
	require.NoError(t, err)
	defer p2pSender.Close()
	te.publisher.SetRoot(adCCid)
	err = announce.Send(t.Context(), adCCid, te.publisher.Addrs(), p2pSender)
	require.NoError(t, err)

	// Assert that there is no announce pending processing since no explicit announce was made to
	// storetheindex ingester.
	te.ingester.syncInProgressMu.Lock()
	_, found := te.ingester.syncInProgress[te.pubHost.ID()]
	te.ingester.syncInProgressMu.Unlock()
	require.False(t, found)

	// This sleep is required to make sure that the messages arrive to the blocking channel in the intended order
	time.Sleep(time.Second)

	// Block head ad which should block explicit Announce call made to the ingester.
	blockedReads.add(headCid)

	// Make an explicit announcement of head ad while ad sync triggered by
	// publisher.UpdateRoot is still blocked. Note that the background handling
	// of the announce should get blocked since headCid is also in the block
	// list.
	err = te.ingester.Announce(t.Context(), headCid, pubAddrInfo)
	require.NoError(t, err)

	// Unblock the sync triggered by publisher.UpdateRoot which should:
	// 1. cause the ad chain C->B->A to be downloaded.
	// 2. work to be assigned to the ingest worker which should not be processed until the
	//    blocked background sync started by the explicit announce is unblocked.
	<-hitBlockedRead

	// Assert that no multihashes are indexed since entries processing should be blocked.
	requireNotIndexed(t, te.ingester.indexer, te.pubHost.ID(), mhs)

	// Now unblock the background sync started by the explicit announce, which casues the head
	// ad (D) to also be downloaded, and should eventually get indexed
	<-hitBlockedRead

	// Now that there is nothing blocked anymore, and the ingest has learn about all the ads,
	// i,e, C->B->A through publisher.UpdateRoot, and D through explicit announce, all the entries
	// should get indexed eventually.
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), mhs)
}

func TestGetEntryDataFromCar(t *testing.T) {
	tempDir := t.TempDir()
	cfgWithMirror := defaultTestIngestConfig
	cfgWithMirror.AdvertisementMirror.MainMode = config.MainModeReadWrite
	cfgWithMirror.AdvertisementMirror.Main.Type = "local"
	cfgWithMirror.AdvertisementMirror.Main.Local.BasePath = tempDir

	te := setupTestEnv(t, true, func(optCfg *testEnvOpts) {
		optCfg.ingestConfig = &cfgWithMirror
	})

	cCid := typehelpers.RandomAdBuilder{
		EntryBuilders: carTestEntryBuilders(),
	}.Build(t, te.publisherLinkSys, te.publisherPriv)

	cAdNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, cCid, schema.AdvertisementPrototype)
	require.NoError(t, err)
	cAd, err := schema.UnwrapAdvertisement(cAdNode)
	require.NoError(t, err)

	// Chain of 3 ads, A<-B<-C, here head is C.
	allAds := typehelpers.AllAds(t, cAd, te.publisherLinkSys)
	rootAd := allAds[len(allAds)-1]
	rootAd.Addresses = nil

	ctx := t.Context()
	te.publisher.SetRoot(cCid.(cidlink.Link).Cid)

	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}
	_, err = te.ingester.Sync(ctx, peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	allMhs := typehelpers.AllMultihashesFromAdChain(t, cAd, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)

	dir, err := os.Open(tempDir)
	require.NoError(t, err)
	names, err := dir.Readdirnames(-1)
	dir.Close()
	require.NoError(t, err)
	var carCount, headCount int
	carSuffix := carstore.CarFileSuffix
	if cfgWithMirror.AdvertisementMirror.Main.Compress == carstore.Gzip {
		carSuffix += carstore.GzipFileSuffix
	}
	for _, name := range names {
		if strings.HasSuffix(name, carSuffix) {
			carCount++
		} else if strings.HasSuffix(name, carstore.HeadFileSuffix) {
			headCount++
		}
	}
	require.Equal(t, carTestAdCount, carCount)
	require.Equal(t, 1, headCount)

	// Read CAR file.
	adBlock, _, err := te.ingester.mirror.readMain(ctx, cCid.(cidlink.Link).Cid, false)
	require.NoError(t, err)
	defer adBlock.Close()
	require.NotZero(t, len(adBlock.Data))

	entriesCid := cAd.Entries.(cidlink.Link).Cid

	// Check that the data is a valid advertisement.
	adv, err := adBlock.Advertisement()
	require.NoError(t, err)
	require.Equal(t, entriesCid, adv.Entries.(cidlink.Link).Cid)

	// Check the first entries block looks correct.
	require.NotNil(t, adBlock.Entries)
	entBlock := <-adBlock.Entries
	require.NoError(t, entBlock.Err)
	require.Equal(t, entriesCid, entBlock.Cid)
	require.NotZero(t, len(entBlock.Data))

	// Check that the data is a valid EntryChunk.
	chunk, err := entBlock.EntryChunk()
	require.NoError(t, err)
	require.Equal(t, 10, len(chunk.Entries))

	// Check for expected number of entries blocks.
	count := 1
	for entBlock = range adBlock.Entries {
		require.NoError(t, entBlock.Err)
		require.NotZero(t, len(entBlock.Data))
		require.True(t, entBlock.Cid.Defined())
		count++
	}
	require.Equal(t, carTestChunkCount, count)

	// Do a resync and see that multihashes are pulled from CAR files.
	_, err = te.ingester.Sync(ctx, peerInfo, 0, true, cid.Undef)
	require.NoError(t, err)

	allMhs = typehelpers.AllMultihashesFromAdChain(t, cAd, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)

	require.Equal(t, carTestMirrorMHs, int(te.ingester.MultihashesFromMirror()))
}

func TestIngestRepairsTruncatedMainCarFromPublisher(t *testing.T) {
	mainDir := t.TempDir()
	cfg := defaultTestIngestConfig
	cfg.AdvertisementMirror.MainMode = config.MainModeReadWrite
	cfg.AdvertisementMirror.Main.Type = "local"
	cfg.AdvertisementMirror.Main.Local.BasePath = mainDir

	te := setupTestEnv(t, true, func(optCfg *testEnvOpts) {
		optCfg.ingestConfig = &cfg
	})

	headCid, cAd, allMhs, peerInfo := publishAndSyncChunkAds(t, te)
	require.Zero(t, te.ingester.MultihashesFromMirror())

	cars := listCarFiles(t, mainDir, carstore.CarFileSuffix)
	require.Len(t, cars, carTestAdCount)
	origSizes := fileSizes(t, cars)
	truncateCarFiles(t, cars)

	requireCarUnusableView(t)
	before := carUnusableMetricCount(t, "main", mainDir, "")
	_, err := te.ingester.Sync(t.Context(), peerInfo, 0, true, cid.Undef)
	require.NoError(t, err)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)
	require.Zero(t, te.ingester.MultihashesFromMirror())
	require.Equal(t, before+int64(carTestAdCount), carUnusableMetricCount(t, "main", mainDir, ""))

	for _, path := range cars {
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, origSizes[path], info.Size(), "truncated Main CAR %s was not rewritten", path)
	}
	requireCompleteCar(t, te, headCid, cAd.Entries.(cidlink.Link).Cid)
}

func TestIngestUsesExternalCarAndRewritesTruncatedMain(t *testing.T) {
	mainDir := t.TempDir()
	extDir := t.TempDir()
	cfg := defaultTestIngestConfig
	cfg.AdvertisementMirror.MainMode = config.MainModeReadWrite
	cfg.AdvertisementMirror.Main.Type = "local"
	cfg.AdvertisementMirror.Main.Local.BasePath = mainDir
	cfg.AdvertisementMirror.External = []config.StoreConfig{{
		Config: filestore.Config{
			Type: "local",
			Local: filestore.LocalConfig{
				BasePath: extDir,
			},
		},
	}}

	te := setupTestEnv(t, true, func(optCfg *testEnvOpts) {
		optCfg.ingestConfig = &cfg
	})

	headCid, cAd, allMhs, peerInfo := publishAndSyncChunkAds(t, te)
	require.Zero(t, te.ingester.MultihashesFromMirror())

	copyDirContents(t, mainDir, extDir)
	cars := listCarFiles(t, mainDir, carstore.CarFileSuffix)
	require.Len(t, cars, carTestAdCount)
	origSizes := fileSizes(t, cars)
	truncateCarFiles(t, cars)

	requireCarUnusableView(t)
	beforeMain := carUnusableMetricCount(t, "main", mainDir, "")
	beforeExt := carUnusableMetricCount(t, "external", extDir, "")
	_, err := te.ingester.Sync(t.Context(), peerInfo, 0, true, cid.Undef)
	require.NoError(t, err)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)
	require.Equal(t, carTestMirrorMHs, int(te.ingester.MultihashesFromMirror()))
	require.Equal(t, beforeMain+int64(carTestAdCount), carUnusableMetricCount(t, "main", mainDir, ""))
	require.Equal(t, beforeExt, carUnusableMetricCount(t, "external", extDir, ""), "complete External CARs must not be counted as unusable")

	for _, path := range cars {
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, origSizes[path], info.Size(), "truncated Main CAR %s was not rewritten from External", path)
	}
	requireCompleteCar(t, te, headCid, cAd.Entries.(cidlink.Link).Cid)
}

func TestIngestFallsBackWhenExternalCarIncomplete(t *testing.T) {
	mainDir := t.TempDir()
	extDir := t.TempDir()
	cfg := defaultTestIngestConfig
	cfg.AdvertisementMirror.MainMode = config.MainModeReadWrite
	cfg.AdvertisementMirror.Main.Type = "local"
	cfg.AdvertisementMirror.Main.Local.BasePath = mainDir
	cfg.AdvertisementMirror.External = []config.StoreConfig{{
		Config: filestore.Config{
			Type: "local",
			Local: filestore.LocalConfig{
				BasePath: extDir,
			},
		},
	}}

	te := setupTestEnv(t, true, func(optCfg *testEnvOpts) {
		optCfg.ingestConfig = &cfg
	})

	headCid, cAd, allMhs, peerInfo := publishAndSyncChunkAds(t, te)
	copyDirContents(t, mainDir, extDir)
	truncateCarFiles(t, listCarFiles(t, mainDir, carstore.CarFileSuffix))
	truncateCarFiles(t, listCarFiles(t, extDir, carstore.CarFileSuffix))

	requireCarUnusableView(t)
	beforeMain := carUnusableMetricCount(t, "main", mainDir, "")
	beforeExt := carUnusableMetricCount(t, "external", extDir, "")
	_, err := te.ingester.Sync(t.Context(), peerInfo, 0, true, cid.Undef)
	require.NoError(t, err)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)
	require.Zero(t, te.ingester.MultihashesFromMirror(), "incomplete mirror CARs must not be ingested")
	require.Equal(t, beforeMain+int64(carTestAdCount), carUnusableMetricCount(t, "main", mainDir, ""))
	require.Equal(t, beforeExt+int64(carTestAdCount), carUnusableMetricCount(t, "external", extDir, ""))
	requireCompleteCar(t, te, headCid, cAd.Entries.(cidlink.Link).Cid)
}

func TestIngestFallsBackWhenCarEntriesWrongOrder(t *testing.T) {
	mainDir := t.TempDir()
	cfg := defaultTestIngestConfig
	cfg.AdvertisementMirror.MainMode = config.MainModeReadWrite
	cfg.AdvertisementMirror.Main.Type = "local"
	cfg.AdvertisementMirror.Main.Local.BasePath = mainDir

	te := setupTestEnv(t, true, func(optCfg *testEnvOpts) {
		optCfg.ingestConfig = &cfg
	})

	headCid, cAd, allMhs, peerInfo := publishAndSyncChunkAds(t, te)
	for _, path := range listCarFiles(t, mainDir, carstore.CarFileSuffix) {
		roots, blobs := readCarBlobs(t, path)
		require.Greater(t, len(blobs), 2, path)
		for i, j := 1, len(blobs)-1; i < j; i, j = i+1, j-1 {
			blobs[i], blobs[j] = blobs[j], blobs[i]
		}
		writeCarBlobs(t, path, roots, blobs)
	}

	requireCarUnusableView(t)
	before := carUnusableMetricCount(t, "main", mainDir, string(carstore.ErrUnusableUnexpectedEntry))
	_, err := te.ingester.Sync(t.Context(), peerInfo, 0, true, cid.Undef)
	require.NoError(t, err)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)
	require.Zero(t, te.ingester.MultihashesFromMirror(), "reordered CAR must not be ingested")
	require.Equal(t, before+int64(carTestAdCount), carUnusableMetricCount(t, "main", mainDir, string(carstore.ErrUnusableUnexpectedEntry)))
	requireCompleteCar(t, te, headCid, cAd.Entries.(cidlink.Link).Cid)
}

func TestIngestFallsBackWhenCarHasUnrelatedBlocks(t *testing.T) {
	mainDir := t.TempDir()
	cfg := defaultTestIngestConfig
	cfg.AdvertisementMirror.MainMode = config.MainModeReadWrite
	cfg.AdvertisementMirror.Main.Type = "local"
	cfg.AdvertisementMirror.Main.Local.BasePath = mainDir

	te := setupTestEnv(t, true, func(optCfg *testEnvOpts) {
		optCfg.ingestConfig = &cfg
	})

	headCid, cAd, allMhs, peerInfo := publishAndSyncChunkAds(t, te)
	extra := []byte("unrelated-blob")
	extraCid, err := cid.V1Builder{Codec: cid.Raw, MhType: multihash.SHA2_256}.Sum(extra)
	require.NoError(t, err)
	for _, path := range listCarFiles(t, mainDir, carstore.CarFileSuffix) {
		roots, blobs := readCarBlobs(t, path)
		blobs = append(blobs, carBlob{cid: extraCid, data: extra})
		writeCarBlobs(t, path, roots, blobs)
	}

	requireCarUnusableView(t)
	before := carUnusableMetricCount(t, "main", mainDir, string(carstore.ErrUnusableExtraEntries))
	_, err = te.ingester.Sync(t.Context(), peerInfo, 0, true, cid.Undef)
	require.NoError(t, err)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)
	require.Zero(t, te.ingester.MultihashesFromMirror(), "CAR with unrelated blocks must not be ingested")
	require.Equal(t, before+int64(carTestAdCount), carUnusableMetricCount(t, "main", mainDir, string(carstore.ErrUnusableExtraEntries)))
	requireCompleteCar(t, te, headCid, cAd.Entries.(cidlink.Link).Cid)
}

func publishAndSyncChunkAds(t *testing.T, te *testEnv) (cid.Cid, *schema.Advertisement, []multihash.Multihash, peer.AddrInfo) {
	t.Helper()
	cCid := typehelpers.RandomAdBuilder{
		EntryBuilders: carTestEntryBuilders(),
	}.Build(t, te.publisherLinkSys, te.publisherPriv)

	cAdNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, cCid, schema.AdvertisementPrototype)
	require.NoError(t, err)
	cAd, err := schema.UnwrapAdvertisement(cAdNode)
	require.NoError(t, err)

	te.publisher.SetRoot(cCid.(cidlink.Link).Cid)
	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}
	_, err = te.ingester.Sync(t.Context(), peerInfo, 0, false, cid.Undef)
	require.NoError(t, err)

	allMhs := typehelpers.AllMultihashesFromAdChain(t, cAd, te.publisherLinkSys)
	requireIndexedEventually(t, te.ingester.indexer, te.pubHost.ID(), allMhs)
	return cCid.(cidlink.Link).Cid, cAd, allMhs, peerInfo
}

// Make new indexer engine
func mkIndexer(t *testing.T, withCache bool) *engine.Engine {
	return engine.New(memory.New())
}

func mkRegistry(t *testing.T) *registry.Registry {
	discoveryCfg := config.Discovery{
		Policy: config.Policy{
			Allow:   true,
			Publish: true,
		},
	}
	reg, err := registry.New(t.Context(), discoveryCfg, nil)
	require.NoError(t, err)
	return reg
}

func mkProvLinkSystem(ds datastore.Batching) ipld.LinkSystem {
	lsys := cidlink.DefaultLinkSystem()
	lsys.StorageReadOpener = func(lctx ipld.LinkContext, lnk ipld.Link) (io.Reader, error) {
		c := lnk.(cidlink.Link).Cid
		val, err := ds.Get(lctx.Ctx, datastore.NewKey(c.String()))
		if err != nil {
			return nil, err
		}
		return bytes.NewBuffer(val), nil
	}
	lsys.StorageWriteOpener = func(lctx ipld.LinkContext) (io.Writer, ipld.BlockWriteCommitter, error) {
		buf := bytes.NewBuffer(nil)
		return buf, func(lnk ipld.Link) error {
			c := lnk.(cidlink.Link).Cid
			return ds.Put(lctx.Ctx, datastore.NewKey(c.String()), buf.Bytes())
		}, nil
	}
	return lsys
}
func mkMockPublisher(t *testing.T, pubHost, testHost host.Host, store datastore.Batching) (dagsync.Publisher, ipld.LinkSystem) {
	lsys := mkProvLinkSystem(store)
	privKey := pubHost.Peerstore().PrivKey(pubHost.ID())
	pub, err := ipnisync.NewPublisher(lsys, privKey, ipnisync.WithStreamHost(pubHost), ipnisync.WithHeadTopic(defaultTestIngestConfig.PubSubTopic))
	require.NoError(t, err)
	t.Cleanup(func() {
		pub.Close()
	})
	return pub, lsys
}

func mkIngest(t *testing.T, h host.Host) (*Ingester, *registry.Registry) {
	return mkIngestWithConfig(t, h, defaultTestIngestConfig)
}

func mkIngestWithConfig(t *testing.T, h host.Host, cfg config.Ingest) (*Ingester, *registry.Registry) {
	store := dssync.MutexWrap(datastore.NewMapDatastore())
	tmpStore := dssync.MutexWrap(datastore.NewMapDatastore())
	reg := mkRegistry(t)
	core := mkIndexer(t, true)
	ing, err := NewIngester(cfg, h, core, reg, store, tmpStore)
	require.NoError(t, err)

	t.Cleanup(func() {
		require.NoError(t, ing.Close())
		reg.Close()
		require.NoError(t, core.Close())
	})

	return ing, reg
}

func connectHosts(t *testing.T, srcHost, dstHost host.Host) {
	srcHost.Peerstore().AddAddrs(dstHost.ID(), dstHost.Addrs(), time.Hour)
	dstHost.Peerstore().AddAddrs(srcHost.ID(), srcHost.Addrs(), time.Hour)
	err := srcHost.Connect(t.Context(), dstHost.Peerstore().PeerInfo(dstHost.ID()))
	require.NoError(t, err)
}

func newRandomLinkedList(t *testing.T, lsys ipld.LinkSystem, size int) (ipld.Link, []multihash.Multihash) {
	var out []multihash.Multihash
	var nextLnk ipld.Link
	rnd := random.New()
	for range size {
		mhs := rnd.Multihashes(testEntriesChunkSize)
		chunk := &schema.EntryChunk{
			Entries: mhs,
			Next:    nextLnk,
		}
		node, err := chunk.ToNode()
		require.NoError(t, err)
		lnk, err := lsys.Store(ipld.LinkContext{}, schema.Linkproto, node)
		require.NoError(t, err)
		out = append(out, mhs...)
		nextLnk = lnk
	}
	return nextLnk, out
}

func publishRandomIndexAndAdv(t *testing.T, pub dagsync.Publisher, lsys ipld.LinkSystem, fakeSig bool, metadata []byte, prevAdCid cid.Cid) (cid.Cid, []multihash.Multihash, peer.ID, crypto.PrivKey) {
	return publishRandomIndexAndAdvWithEntriesChunkCount(t, pub, lsys, fakeSig, testEntriesChunkCount, metadata, prevAdCid)
}

func publishRandomIndexAndAdvWithEntriesChunkCount(t *testing.T, pub dagsync.Publisher, lsys ipld.LinkSystem, fakeSig bool, eChunkCount int, metadata []byte, prevAdCid cid.Cid) (cid.Cid, []multihash.Multihash, peer.ID, crypto.PrivKey) {
	priv, pubKey, err := p2ptest.RandTestKeyPair(crypto.Ed25519, 256)
	require.NoError(t, err)

	p, err := peer.IDFromPublicKey(pubKey)
	require.NoError(t, err)

	ctxID := []byte("test-context-id")
	if metadata == nil {
		metadata = []byte("test-metadata")
	}
	addrs := []string{"/ip4/127.0.0.1/tcp/9999"}

	adv := &schema.Advertisement{
		Provider:  p.String(),
		Addresses: addrs,
		ContextID: ctxID,
		Metadata:  metadata,
	}
	if prevAdCid.Defined() {
		adv.PreviousID = cidlink.Link{Cid: prevAdCid}
	}
	var mhs []multihash.Multihash
	if eChunkCount == 0 {
		adv.Entries = schema.NoEntries
	} else {
		adv.Entries, mhs = newRandomLinkedList(t, lsys, eChunkCount)
	}

	if !fakeSig {
		err := adv.Sign(priv)
		require.NoError(t, err)
	}
	node, err := adv.ToNode()
	require.NoError(t, err)
	advLnk, err := lsys.Store(ipld.LinkContext{}, schema.Linkproto, node)
	require.NoError(t, err)
	pub.SetRoot(advLnk.(cidlink.Link).Cid)
	return advLnk.(cidlink.Link).Cid, mhs, p, priv
}

// publishAdvWithExtendedProviders generates an advertisement similarly to other helper functions howveer with extended providers added on top
func publishAdvWithExtendedProviders(t *testing.T,
	provider peer.ID,
	privKey crypto.PrivKey,
	pubKey crypto.PubKey,
	pub dagsync.Publisher,
	lsys ipld.LinkSystem,
	prevAdId cid.Cid,
	contextId string,
	metadata []byte,
	extProvOverride bool) (*schema.Advertisement, cid.Cid, []multihash.Multihash) {

	rnd := random.New()
	eChunkCount := rnd.IntN(15) + 1
	extProvsNum := rnd.IntN(5) + 1

	if metadata == nil {
		metadata = []byte("test-metadata")
	}
	addrs := []string{"/ip4/127.0.0.1/tcp/9999"}
	mhsLnk, mhs := newRandomLinkedList(t, lsys, eChunkCount)

	adv := &schema.Advertisement{
		Provider:  provider.String(),
		Addresses: addrs,
		Entries:   mhsLnk,
		ContextID: []byte(contextId),
		Metadata:  metadata,
		ExtendedProvider: &schema.ExtendedProvider{
			Providers: []schema.Provider{},
			Override:  extProvOverride,
		},
	}

	if prevAdId != cid.Undef {
		adv.PreviousID = cidlink.Link{Cid: prevAdId}
	}

	// Generating extended providers
	epKeys := map[string]crypto.PrivKey{}
	for i := range extProvsNum {
		epPriv, epPub, err := p2ptest.RandTestKeyPair(crypto.Ed25519, 256)
		require.NoError(t, err)
		epID, err := peer.IDFromPublicKey(epPub)
		require.NoError(t, err)

		epKeys[epID.String()] = epPriv
		adv.ExtendedProvider.Providers = append(adv.ExtendedProvider.Providers, schema.Provider{
			ID:        epID.String(),
			Addresses: rnd.Addrs(1),
			Metadata:  fmt.Appendf(nil, "test-metadata-%d", i),
		})
	}

	// Appending the top level provider
	adv.ExtendedProvider.Providers = append(adv.ExtendedProvider.Providers, schema.Provider{
		ID:        provider.String(),
		Addresses: addrs,
		Metadata:  []byte{},
	})
	epKeys[provider.String()] = privKey

	err := adv.SignWithExtendedProviders(privKey, func(s string) (crypto.PrivKey, error) {
		if key, ok := epKeys[s]; ok {
			return key, nil
		}
		return nil, fmt.Errorf("pk not found")
	})
	require.NoError(t, err)

	node, err := adv.ToNode()
	require.NoError(t, err)
	advLnk, err := lsys.Store(ipld.LinkContext{}, schema.Linkproto, node)
	require.NoError(t, err)
	pub.SetRoot(advLnk.(cidlink.Link).Cid)
	return adv, advLnk.(cidlink.Link).Cid, mhs
}

func publishAdWithEmptyExtendedProviders(t *testing.T,
	provider peer.ID,
	privKey crypto.PrivKey,
	pubKey crypto.PubKey,
	pub dagsync.Publisher,
	lsys ipld.LinkSystem,
	prevAdId cid.Cid,
	contextId string,
	metadata []byte) (*schema.Advertisement, cid.Cid, []multihash.Multihash) {

	rnd := random.New()
	eChunkCount := rnd.IntN(15) + 1

	if metadata == nil {
		metadata = []byte("test-metadata")
	}
	addrs := []string{"/ip4/127.0.0.1/tcp/9999"}
	mhsLnk, mhs := newRandomLinkedList(t, lsys, eChunkCount)

	adv := &schema.Advertisement{
		Provider:  provider.String(),
		Addresses: addrs,
		Entries:   mhsLnk,
		ContextID: []byte(contextId),
		Metadata:  metadata,
		ExtendedProvider: &schema.ExtendedProvider{
			Providers: []schema.Provider{},
			Override:  false,
		},
	}

	if prevAdId != cid.Undef {
		adv.PreviousID = cidlink.Link{Cid: prevAdId}
	}

	err := adv.SignWithExtendedProviders(privKey, func(s string) (crypto.PrivKey, error) {
		panic("should not be called")
	})
	require.NoError(t, err)

	node, err := adv.ToNode()
	require.NoError(t, err)
	advLnk, err := lsys.Store(ipld.LinkContext{}, schema.Linkproto, node)
	require.NoError(t, err)
	pub.SetRoot(advLnk.(cidlink.Link).Cid)
	return adv, advLnk.(cidlink.Link).Cid, mhs
}

func publishRemovalAd(t *testing.T, pub dagsync.Publisher, lsys ipld.LinkSystem, fakeSig bool, providerID peer.ID, priv crypto.PrivKey) cid.Cid {
	ctxID := []byte("test-context-id")
	addrs := []string{"/ip4/127.0.0.1/tcp/9999"}

	adv := &schema.Advertisement{
		Provider:  providerID.String(),
		Addresses: addrs,
		Entries:   schema.NoEntries,
		ContextID: ctxID,
		Metadata:  nil,
		IsRm:      true,
	}
	if !fakeSig {
		err := adv.Sign(priv)
		require.NoError(t, err)
	}

	node, err := adv.ToNode()
	require.NoError(t, err)
	advLnk, err := lsys.Store(ipld.LinkContext{}, schema.Linkproto, node)
	require.NoError(t, err)
	pub.SetRoot(advLnk.(cidlink.Link).Cid)
	return advLnk.(cidlink.Link).Cid
}

func checkAllIndexed(ix indexer.Interface, p peer.ID, mhs []multihash.Multihash) error {
	for _, mh := range mhs {
		values, exists, err := ix.Get(mh)
		if err != nil {
			return err
		}
		if !exists {
			return errors.New("index not found")
		}
		var found bool
		for _, v := range values {
			if v.ProviderID == p {
				found = true
				break
			}
		}
		if !found {
			return errors.New("index not found for provider")
		}
	}
	return nil
}

func requireIndexedEventually(t *testing.T, ix indexer.Interface, p peer.ID, mhs []multihash.Multihash) {
	t.Helper()
	require.Eventually(t, func() bool {
		return checkAllIndexed(ix, p, mhs) == nil
	}, testRetryTimeout, testRetryInterval, "Expected all multihashes from %s to have been indexed eventually", p.String())
}

func verifyStatusTime(t *testing.T, got *time.Time, notBefore, notAfter time.Time) {
	t.Helper()
	require.NotNil(t, got)
	require.Equal(t, time.UTC, got.Location())
	notBefore = notBefore.UTC().Truncate(time.Microsecond)
	notAfter = notAfter.UTC().Truncate(time.Microsecond)
	require.False(t, got.Before(notBefore), "timestamp %s is before %s", got.Format(time.RFC3339Nano), notBefore.Format(time.RFC3339Nano))
	require.False(t, got.After(notAfter), "timestamp %s is after %s", got.Format(time.RFC3339Nano), notAfter.Format(time.RFC3339Nano))
}

type testEnv struct {
	publisher        dagsync.Publisher
	pubHost          host.Host
	pubStore         datastore.Batching
	publisherPriv    crypto.PrivKey
	ingesterPriv     crypto.PrivKey
	publisherLinkSys ipld.LinkSystem
	ingester         *Ingester
	ingesterHost     host.Host
	reg              *registry.Registry
}

func TestGetAdState(t *testing.T) {
	te := setupTestEnv(t, false)
	publisher := te.pubHost.ID()
	ads := random.Cids(4)

	state, err := te.ingester.GetAdState(t.Context(), ads[0])
	require.NoError(t, err)
	require.Equal(t, AdState{}, state)
	require.False(t, state.Indexed())

	before := time.Now()
	require.NoError(t, te.ingester.MarkAdProcessed(publisher, ads[0]))
	after := time.Now()
	state, err = te.ingester.GetAdState(t.Context(), ads[0])
	require.NoError(t, err)
	verifyStatusTime(t, state.IndexedTime, before, after)
	state.IndexedTime = nil
	require.Equal(t, AdState{Known: true, Processed: true}, state)
	require.True(t, state.Indexed())

	require.NoError(t, te.ingester.markAdUnprocessed(ads[1], true))
	state, err = te.ingester.GetAdState(t.Context(), ads[1])
	require.NoError(t, err)
	require.Equal(t, AdState{Known: true, Resync: true}, state)
	require.False(t, state.Indexed())

	require.NoError(t, te.ingester.markAdUnprocessed(ads[2], false))
	state, err = te.ingester.GetAdState(t.Context(), ads[2])
	require.NoError(t, err)
	require.Equal(t, AdState{Known: true}, state)
	require.False(t, state.Indexed())

	require.NoError(t, te.ingester.markAdProcessed(publisher, ads[3], true, false))
	state, err = te.ingester.GetAdState(t.Context(), ads[3])
	require.NoError(t, err)
	require.Nil(t, state.IndexedTime)
	require.Equal(t, AdState{Known: true, Processed: true, Frozen: true}, state)
	require.False(t, state.Indexed())
}

func TestIndexedTimeStoredAndRead(t *testing.T) {
	te := setupTestEnv(t, false)
	publisher := te.pubHost.ID()
	ad := random.Cids(1)[0]

	before := time.Now()
	require.NoError(t, te.ingester.MarkAdProcessed(publisher, ad))
	after := time.Now()

	raw, err := te.ingester.ds.Get(t.Context(), datastore.NewKey(adProcessedPrefix+ad.String()))
	require.NoError(t, err)
	require.Len(t, raw, 1+adProcessedMarkerTimeLen)
	require.Equal(t, adMarkerProcessed, raw[0])
	storedMicros := binary.LittleEndian.Uint64(raw[1:])
	require.NotZero(t, storedMicros)

	state, err := te.ingester.GetAdState(t.Context(), ad)
	require.NoError(t, err)
	require.True(t, state.Indexed())
	verifyStatusTime(t, state.IndexedTime, before, after)
	require.Equal(t, storedMicros, uint64(state.IndexedTime.UnixMicro()))

	marker, err := te.ingester.adAlreadyProcessed(t.Context(), ad)
	require.NoError(t, err)
	require.Equal(t, storedMicros, marker.ModifiedAt)
}

func TestIndexedTimeLegacyMarkerHasNoTimestamp(t *testing.T) {
	te := setupTestEnv(t, false)
	ad := random.Cids(1)[0]

	require.NoError(t, te.ingester.ds.Put(
		t.Context(),
		datastore.NewKey(adProcessedPrefix+ad.String()),
		[]byte{adMarkerProcessed},
	))

	state, err := te.ingester.GetAdState(t.Context(), ad)
	require.NoError(t, err)
	require.True(t, state.Indexed())
	require.Nil(t, state.IndexedTime)

	marker, err := te.ingester.adAlreadyProcessed(t.Context(), ad)
	require.NoError(t, err)
	require.Zero(t, marker.ModifiedAt)
}

func TestIndexedTimeExactRoundTrip(t *testing.T) {
	te := setupTestEnv(t, false)
	ad := random.Cids(1)[0]
	want := time.Date(2024, 6, 15, 12, 30, 45, 123456000, time.UTC)

	require.NoError(t, te.ingester.ds.Put(
		t.Context(),
		datastore.NewKey(adProcessedPrefix+ad.String()),
		encodeAdProcessedMarker(adMarkerProcessed, want),
	))

	state, err := te.ingester.GetAdState(t.Context(), ad)
	require.NoError(t, err)
	require.True(t, state.Indexed())
	require.NotNil(t, state.IndexedTime)
	require.True(t, state.IndexedTime.Equal(want))
}

func TestSkippedTimeExactRoundTrip(t *testing.T) {
	te := setupTestEnv(t, false)
	ad := random.Cids(1)[0]
	want := time.Date(2024, 6, 15, 12, 30, 45, 123456000, time.UTC)

	require.NoError(t, te.ingester.ds.Put(
		t.Context(),
		datastore.NewKey(adProcessedPrefix+ad.String()),
		encodeAdProcessedMarker(adMarkerSkipped, want),
	))
	require.NoError(t, te.ingester.ds.Put(
		t.Context(),
		datastore.NewKey(adSkipReasonPrefix+ad.String()),
		[]byte("decodeErr"),
	))

	state, err := te.ingester.GetAdState(t.Context(), ad)
	require.NoError(t, err)
	require.True(t, state.Skipped)
	require.False(t, state.Indexed())
	require.Nil(t, state.IndexedTime)
	require.NotNil(t, state.SkippedTime)
	require.True(t, state.SkippedTime.Equal(want))
}

func TestIndexedTimeTrailingBytesStillDecoded(t *testing.T) {
	te := setupTestEnv(t, false)
	ad := random.Cids(1)[0]
	want := time.Date(2024, 6, 15, 12, 30, 45, 123456000, time.UTC)
	raw := append(encodeAdProcessedMarker(adMarkerProcessed, want), 0xFF, 0x00)

	require.NoError(t, te.ingester.ds.Put(t.Context(), datastore.NewKey(adProcessedPrefix+ad.String()), raw))

	state, err := te.ingester.GetAdState(t.Context(), ad)
	require.NoError(t, err)
	require.True(t, state.Indexed())
	require.NotNil(t, state.IndexedTime)
	require.True(t, state.IndexedTime.Equal(want))
}

func TestIndexedTimeNotSetWhenNotIndexed(t *testing.T) {
	te := setupTestEnv(t, false)
	publisher := te.pubHost.ID()
	ads := random.Cids(3)

	before := time.Now()
	require.NoError(t, te.ingester.MarkAdSkipped(publisher, ads[0], "decodeErr", false))
	after := time.Now()
	state, err := te.ingester.GetAdState(t.Context(), ads[0])
	require.NoError(t, err)
	require.False(t, state.Indexed())
	require.Nil(t, state.IndexedTime)
	verifyStatusTime(t, state.SkippedTime, before, after)
	marker, err := te.ingester.adAlreadyProcessed(t.Context(), ads[0])
	require.NoError(t, err)
	require.NotZero(t, marker.ModifiedAt)
	require.Equal(t, marker.ModifiedAt, uint64(state.SkippedTime.UnixMicro()))

	require.NoError(t, te.ingester.markAdProcessed(publisher, ads[1], true, false))
	state, err = te.ingester.GetAdState(t.Context(), ads[1])
	require.NoError(t, err)
	require.True(t, state.Frozen)
	require.False(t, state.Indexed())
	require.Nil(t, state.IndexedTime)
	require.Nil(t, state.SkippedTime)
	marker, err = te.ingester.adAlreadyProcessed(t.Context(), ads[1])
	require.NoError(t, err)
	require.NotZero(t, marker.ModifiedAt)

	require.NoError(t, te.ingester.MarkAdProcessed(publisher, ads[2]))
	require.NoError(t, te.ingester.markAdUnprocessed(ads[2], true))
	state, err = te.ingester.GetAdState(t.Context(), ads[2])
	require.NoError(t, err)
	require.True(t, state.Resync)
	require.False(t, state.Indexed())
	require.Nil(t, state.IndexedTime)
	require.Nil(t, state.SkippedTime)
	marker, err = te.ingester.adAlreadyProcessed(t.Context(), ads[2])
	require.NoError(t, err)
	require.Zero(t, marker.ModifiedAt)
}

func TestIndexedTimeUpdatedOnReprocess(t *testing.T) {
	te := setupTestEnv(t, false)
	publisher := te.pubHost.ID()
	ad := random.Cids(1)[0]

	require.NoError(t, te.ingester.MarkAdProcessed(publisher, ad))
	first, err := te.ingester.adAlreadyProcessed(t.Context(), ad)
	require.NoError(t, err)
	require.NotZero(t, first.ModifiedAt)

	time.Sleep(2 * time.Millisecond)
	require.NoError(t, te.ingester.MarkAdProcessed(publisher, ad))
	second, err := te.ingester.adAlreadyProcessed(t.Context(), ad)
	require.NoError(t, err)
	require.Greater(t, second.ModifiedAt, first.ModifiedAt)

	state, err := te.ingester.GetAdState(t.Context(), ad)
	require.NoError(t, err)
	require.Equal(t, second.ModifiedAt, uint64(state.IndexedTime.UnixMicro()))
}

func TestAdStateIndexed(t *testing.T) {
	tests := []struct {
		name  string
		state AdState
		want  bool
	}{
		{name: "empty", state: AdState{}, want: false},
		{name: "processed", state: AdState{Processed: true}, want: true},
		{name: "resync", state: AdState{Resync: true}, want: false},
		{name: "processed and resync", state: AdState{Processed: true, Resync: true}, want: false},
		{name: "frozen", state: AdState{Frozen: true}, want: false},
		{name: "processed and frozen", state: AdState{Processed: true, Frozen: true}, want: false},
		{name: "all flags", state: AdState{Processed: true, Resync: true, Frozen: true}, want: false},
		{name: "skipped", state: AdState{Processed: true, Skipped: true, SkipReason: "malformedErr"}, want: false},
		{name: "skipped and frozen", state: AdState{Processed: true, Skipped: true, SkipReason: "decodeErr", Frozen: true}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, tt.state.Indexed())
		})
	}
}

func TestAdStateByMarkerByte(t *testing.T) {
	te := setupTestEnv(t, false)
	publisher := te.pubHost.ID()
	ads := random.Cids(5)

	// Test marker byte 0 (unprocessed) via markAdUnprocessed
	require.NoError(t, te.ingester.markAdUnprocessed(ads[0], false))
	state, err := te.ingester.GetAdState(t.Context(), ads[0])
	require.NoError(t, err)
	require.True(t, state.Known)
	require.False(t, state.Processed)
	require.False(t, state.Skipped)
	require.False(t, state.Resync)
	require.False(t, state.Indexed())

	// Test marker byte 1 (processed) via MarkAdProcessed
	before := time.Now()
	require.NoError(t, te.ingester.MarkAdProcessed(publisher, ads[1]))
	after := time.Now()
	state, err = te.ingester.GetAdState(t.Context(), ads[1])
	require.NoError(t, err)
	require.True(t, state.Known)
	require.True(t, state.Processed)
	require.False(t, state.Skipped)
	require.False(t, state.Resync)
	require.True(t, state.Indexed())
	verifyStatusTime(t, state.IndexedTime, before, after)

	// Test marker byte 2 (resync) via markAdUnprocessed(forResync=true)
	require.NoError(t, te.ingester.markAdUnprocessed(ads[2], true))
	state, err = te.ingester.GetAdState(t.Context(), ads[2])
	require.NoError(t, err)
	require.True(t, state.Known)
	require.False(t, state.Processed)
	require.False(t, state.Skipped)
	require.True(t, state.Resync)
	require.False(t, state.Indexed())

	// Test marker byte 3 (skipped) via MarkAdSkipped
	beforeSkip := time.Now()
	require.NoError(t, te.ingester.MarkAdSkipped(publisher, ads[3], "malformedErr", false))
	afterSkip := time.Now()
	state, err = te.ingester.GetAdState(t.Context(), ads[3])
	require.NoError(t, err)
	require.True(t, state.Known)
	require.True(t, state.Processed)
	require.True(t, state.Skipped)
	require.False(t, state.Resync)
	require.Equal(t, "malformedErr", state.SkipReason)
	require.False(t, state.Indexed())
	require.Nil(t, state.IndexedTime)
	verifyStatusTime(t, state.SkippedTime, beforeSkip, afterSkip)

	// Test adAlreadyProcessed for each marker byte
	tests := []struct {
		name           string
		ad             cid.Cid
		want           adProcessedState
		wantModifiedAt bool
	}{
		{name: "unprocessed", ad: ads[0], want: adProcessedState{Known: true}},
		{name: "processed", ad: ads[1], want: adProcessedState{Known: true, Processed: true}, wantModifiedAt: true},
		{name: "resync", ad: ads[2], want: adProcessedState{Known: true, Resync: true}},
		{name: "skipped", ad: ads[3], want: adProcessedState{Known: true, Processed: true, Skipped: true}, wantModifiedAt: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := te.ingester.adAlreadyProcessed(t.Context(), tt.ad)
			require.NoError(t, err)
			if tt.wantModifiedAt {
				require.NotZero(t, got.ModifiedAt)
				got.ModifiedAt = 0
			} else {
				require.Zero(t, got.ModifiedAt)
			}
			require.Equal(t, tt.want, got)
		})
	}
}

func TestAdStateByRawByte(t *testing.T) {
	te := setupTestEnv(t, false)
	ads := random.Cids(5)

	tests := []struct {
		name    string
		marker  byte
		want    AdState
		sidecar string
	}{
		{
			name:   "unprocessed",
			marker: 0,
			want:   AdState{Known: true},
		},
		{
			name:   "processed",
			marker: 1,
			want:   AdState{Known: true, Processed: true},
		},
		{
			name:   "resync",
			marker: 2,
			want:   AdState{Known: true, Resync: true},
		},
		{
			name:    "skipped",
			marker:  3,
			want:    AdState{Known: true, Processed: true, Skipped: true, SkipReason: "decodeErr"},
			sidecar: "decodeErr",
		},
		{
			name:   "undefined",
			marker: 9,
			want:   AdState{Known: true},
		},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ad := ads[i]
			require.NoError(t, te.ingester.ds.Put(context.Background(), datastore.NewKey(adProcessedPrefix+ad.String()), []byte{tt.marker}))
			if tt.sidecar != "" {
				require.NoError(t, te.ingester.ds.Put(context.Background(), datastore.NewKey(adSkipReasonPrefix+ad.String()), []byte(tt.sidecar)))
			}

			state, err := te.ingester.GetAdState(t.Context(), ad)
			require.NoError(t, err)
			require.Equal(t, tt.want, state)
		})
	}
}

func TestAdStateEmptyValue(t *testing.T) {
	te := setupTestEnv(t, false)
	ad := random.Cids(1)[0]

	require.NoError(t, te.ingester.ds.Put(context.Background(), datastore.NewKey(adProcessedPrefix+ad.String()), []byte{}))
	_, err := te.ingester.GetAdState(t.Context(), ad)
	require.Error(t, err)
	require.Contains(t, err.Error(), "empty value")

	_, err = te.ingester.adAlreadyProcessed(t.Context(), ad)
	require.Error(t, err)
}

func TestMarkAdSkipped(t *testing.T) {
	te := setupTestEnv(t, false)
	publisher := te.pubHost.ID()
	ad := random.Cids(1)[0]

	before := time.Now()
	require.NoError(t, te.ingester.MarkAdSkipped(publisher, ad, "decodeErr", false))
	after := time.Now()

	state, err := te.ingester.GetAdState(t.Context(), ad)
	require.NoError(t, err)
	require.True(t, state.Known)
	require.True(t, state.Processed)
	require.True(t, state.Skipped)
	require.Equal(t, "decodeErr", state.SkipReason)
	require.False(t, state.Frozen)
	require.False(t, state.Indexed())
	require.Nil(t, state.IndexedTime)
	verifyStatusTime(t, state.SkippedTime, before, after)

	// Verify sync head updated
	syncCid, ok := te.ingester.getLastKnownSync(publisher)
	require.True(t, ok)
	require.Equal(t, ad, syncCid)

	// Test truncation: reason longer than 256 bytes is truncated on write
	longReason := strings.Repeat("x", 300)
	ad2 := random.Cids(1)[0]
	require.NoError(t, te.ingester.MarkAdSkipped(publisher, ad2, longReason, false))
	state, err = te.ingester.GetAdState(t.Context(), ad2)
	require.NoError(t, err)
	require.Equal(t, 256, len(state.SkipReason))
	require.Equal(t, strings.Repeat("x", 256), state.SkipReason)
}

func TestSkippedAdNotReprocessed(t *testing.T) {
	te := setupTestEnv(t, false)
	publisher := te.pubHost.ID()
	ad := random.Cids(1)[0]

	require.NoError(t, te.ingester.MarkAdSkipped(publisher, ad, "malformedErr", false))

	adState, err := te.ingester.adAlreadyProcessed(t.Context(), ad)
	require.NoError(t, err)
	require.True(t, adState.Known)
	require.True(t, adState.Processed)
	require.True(t, adState.Skipped)
}

func TestAdmittedAdIsPending(t *testing.T) {
	releaseBlock := make(chan struct{})
	blockableLsysOpt, blockedReads, hitBlockedRead := blockableLinkSys(func(l datamodel.Link, fallback func(linking.LinkContext, datamodel.Link) (io.Reader, error)) (io.Reader, error) {
		<-releaseBlock
		return nil, errors.New("blocked read released")
	})
	te := setupTestEnv(t, true, blockableLsysOpt)

	adHead := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 1},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 2},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 3},
		},
	}.Build(t, te.publisherLinkSys, te.publisherPriv)
	allAdLinks := typehelpers.AllAdLinks(t, adHead, te.publisherLinkSys)
	aLink := allAdLinks[0]
	bLink := allAdLinks[1]
	cLink := allAdLinks[2]

	bAdNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, bLink, schema.AdvertisementPrototype)
	require.NoError(t, err)
	bAd, err := schema.UnwrapAdvertisement(bAdNode)
	require.NoError(t, err)
	blockedReads.add(bAd.Entries.(cidlink.Link).Cid)

	te.publisher.SetRoot(cLink.(cidlink.Link).Cid)
	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}

	syncDone := make(chan struct{})
	go func() {
		_, _ = te.ingester.Sync(t.Context(), peerInfo, 0, false, cid.Undef)
		close(syncDone)
	}()
	<-hitBlockedRead

	// A should be processed already (worker processes oldest first)
	aState, err := te.ingester.GetAdState(t.Context(), aLink.(cidlink.Link).Cid)
	require.NoError(t, err)
	require.True(t, aState.Known)
	require.True(t, aState.Processed)

	// C should be pending (admitted but not yet reached by worker)
	cState, err := te.ingester.GetAdState(t.Context(), cLink.(cidlink.Link).Cid)
	require.NoError(t, err)
	require.True(t, cState.Known)
	require.False(t, cState.Processed)
	require.False(t, cState.Resync)

	// Release the block and wait for sync to complete
	close(releaseBlock)
	select {
	case <-syncDone:
	case <-time.After(10 * time.Second):
		t.Fatal("sync did not complete")
	}
}

func TestResyncMarkerNotDowngraded(t *testing.T) {
	te := setupTestEnv(t, false)
	ad := random.Cids(1)[0]

	require.NoError(t, te.ingester.markAdUnprocessed(ad, true))

	state, err := te.ingester.GetAdState(t.Context(), ad)
	require.NoError(t, err)
	require.True(t, state.Known)
	require.True(t, state.Resync)

	// Simulate admission (what processRawAdChain does)
	adState, err := te.ingester.adAlreadyProcessed(t.Context(), ad)
	require.NoError(t, err)
	require.True(t, adState.Known)

	state, err = te.ingester.GetAdState(t.Context(), ad)
	require.NoError(t, err)
	require.True(t, state.Known)
	require.True(t, state.Resync)
	require.False(t, state.Processed)
}

func TestPendingMarkerPersistsAcrossRestart(t *testing.T) {
	ds := dssync.MutexWrap(datastore.NewMapDatastore())
	tmpDs := dssync.MutexWrap(datastore.NewMapDatastore())
	h := dstest.MkTestHost(t)
	reg := mkRegistry(t)
	core := mkIndexer(t, true)
	i, err := NewIngester(defaultTestIngestConfig, h, core, reg, ds, tmpDs)
	require.NoError(t, err)

	ad := random.Cids(1)[0]
	require.NoError(t, i.markAdUnprocessed(ad, false))

	state, err := i.GetAdState(t.Context(), ad)
	require.NoError(t, err)
	require.True(t, state.Known)
	require.False(t, state.Processed)

	require.NoError(t, i.Close())

	i2, err := NewIngester(defaultTestIngestConfig, h, core, reg, ds, tmpDs)
	require.NoError(t, err)
	defer func() {
		i2.Close()
		reg.Close()
		core.Close()
	}()

	state, err = i2.GetAdState(t.Context(), ad)
	require.NoError(t, err)
	require.True(t, state.Known)
	require.False(t, state.Processed)
}

func TestPendingMarkerClearedAfterProcessing(t *testing.T) {
	releaseBlock := make(chan struct{})
	blockableLsysOpt, blockedReads, hitBlockedRead := blockableLinkSys(func(l datamodel.Link, fallback func(linking.LinkContext, datamodel.Link) (io.Reader, error)) (io.Reader, error) {
		<-releaseBlock
		return fallback(linking.LinkContext{}, l)
	})
	te := setupTestEnv(t, true, blockableLsysOpt)

	adHead := typehelpers.RandomAdBuilder{
		EntryBuilders: []typehelpers.EntryBuilder{
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 1},
			typehelpers.RandomEntryChunkBuilder{ChunkCount: 1, EntriesPerChunk: 1, Seed: 2},
		},
	}.Build(t, te.publisherLinkSys, te.publisherPriv)
	allAdLinks := typehelpers.AllAdLinks(t, adHead, te.publisherLinkSys)
	bLink := allAdLinks[1]

	bAdNode, err := te.publisherLinkSys.Load(linking.LinkContext{}, bLink, schema.AdvertisementPrototype)
	require.NoError(t, err)
	bAd, err := schema.UnwrapAdvertisement(bAdNode)
	require.NoError(t, err)
	blockedReads.add(bAd.Entries.(cidlink.Link).Cid)

	te.publisher.SetRoot(bLink.(cidlink.Link).Cid)
	peerInfo := peer.AddrInfo{
		ID:    te.publisher.ID(),
		Addrs: te.publisher.Addrs(),
	}

	syncDone := make(chan struct{})
	go func() {
		_, _ = te.ingester.Sync(t.Context(), peerInfo, 0, false, cid.Undef)
		close(syncDone)
	}()
	<-hitBlockedRead

	// b should be pending
	bState, err := te.ingester.GetAdState(t.Context(), bLink.(cidlink.Link).Cid)
	require.NoError(t, err)
	require.True(t, bState.Known)
	require.False(t, bState.Processed)

	// Release the block and let the sync complete
	blockedReads.rm(bAd.Entries.(cidlink.Link).Cid)
	close(releaseBlock)

	// Wait for sync to finish
	select {
	case <-syncDone:
	case <-time.After(10 * time.Second):
		t.Fatal("sync did not complete")
	}

	// b should now be processed (marker 1, not 0)
	bState, err = te.ingester.GetAdState(t.Context(), bLink.(cidlink.Link).Cid)
	require.NoError(t, err)
	require.True(t, bState.Known)
	require.True(t, bState.Processed)
}

type testEnvOpts struct {
	publisherLinkSysFn func(ds datastore.Batching) ipld.LinkSystem
	ingestConfig       *config.Ingest
}

func setupTestEnv(t *testing.T, shouldConnectHosts bool, opts ...func(*testEnvOpts)) *testEnv {
	testOpt := &testEnvOpts{}
	for _, f := range opts {
		f(testOpt)
	}

	if testOpt.ingestConfig == nil {
		testOpt.ingestConfig = &defaultTestIngestConfig
	}

	srcStore := dssync.MutexWrap(datastore.NewMapDatastore())

	ingesterHost, ingesterPriv := dstest.MkTestHostPK(t)
	t.Cleanup(func() {
		ingesterHost.Network().ResourceManager().Close()
	})
	pubHost, priv := dstest.MkTestHostPK(t)
	t.Cleanup(func() {
		pubHost.Network().ResourceManager().Close()
	})

	i, reg := mkIngestWithConfig(t, ingesterHost, *testOpt.ingestConfig)

	var lsys ipld.LinkSystem
	if testOpt.publisherLinkSysFn != nil {
		lsys = testOpt.publisherLinkSysFn(srcStore)
	} else {
		lsys = mkProvLinkSystem(srcStore)
	}

	pub, err := ipnisync.NewPublisher(lsys, priv, ipnisync.WithStreamHost(pubHost), ipnisync.WithHeadTopic(defaultTestIngestConfig.PubSubTopic))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, pub.Close())
	})

	if shouldConnectHosts {
		connectHosts(t, ingesterHost, pubHost)
	}

	te := &testEnv{
		publisher:        pub,
		publisherPriv:    priv,
		pubHost:          pubHost,
		pubStore:         srcStore,
		publisherLinkSys: lsys,
		ingester:         i,
		ingesterHost:     ingesterHost,
		ingesterPriv:     ingesterPriv,
		reg:              reg,
	}

	return te
}

type errorValueStore struct {
	err error
}

func newErrorValueStore() *errorValueStore {
	return &errorValueStore{
		err: errors.New("dead value store"),
	}
}

func (vs *errorValueStore) Get(_ multihash.Multihash) ([]indexer.Value, bool, error) {
	return nil, false, vs.err
}
func (vs *errorValueStore) Put(_ indexer.Value, _ ...multihash.Multihash) error {
	return vs.err
}

func (vs *errorValueStore) Remove(_ indexer.Value, _ ...multihash.Multihash) error {
	return vs.err
}

func (vs *errorValueStore) RemoveProvider(_ context.Context, _ peer.ID) error {
	return vs.err
}

func (vs *errorValueStore) RemoveProviderContext(_ peer.ID, _ []byte) error {
	return vs.err
}

func (vs *errorValueStore) Size() (int64, error) {
	return 0, vs.err
}

func (vs *errorValueStore) Flush() error {
	return vs.err
}

func (vs *errorValueStore) Close() error {
	return vs.err
}

func (vs *errorValueStore) Stats() (*indexer.Stats, error) {
	return nil, vs.err
}

func (vs *errorValueStore) MeteringAllStats(context.Context, []peer.ID) (*indexer.AllStatsReport, error) {
	return nil, vs.err
}

func (vs *errorValueStore) MeteringScanStatus(context.Context, []peer.ID) (*indexer.ScanStatus, error) {
	return nil, vs.err
}

func (vs *errorValueStore) MeteringTriggerScan(context.Context) error {
	return vs.err
}

func (vs *errorValueStore) MeteringCancelScan(context.Context, string) error {
	return vs.err
}

func TestGetAdStates(t *testing.T) {
	te := setupTestEnv(t, false)
	publisher := te.pubHost.ID()

	adProcessed := random.Cids(1)[0]
	adSkipped := random.Cids(1)[0]
	adResync := random.Cids(1)[0]
	adUnknown := random.Cids(1)[0]

	require.NoError(t, te.ingester.MarkAdProcessed(publisher, adProcessed))
	require.NoError(t, te.ingester.MarkAdSkipped(publisher, adSkipped, "test skip reason", false))
	require.NoError(t, te.ingester.markAdUnprocessed(adResync, true))

	input := []cid.Cid{adProcessed, adSkipped, adResync, adUnknown}
	states, err := te.ingester.GetAdStates(t.Context(), input)
	require.NoError(t, err)
	require.Len(t, states, 4)

	for i, adCid := range input {
		single, err := te.ingester.GetAdState(t.Context(), adCid)
		require.NoError(t, err)
		require.Equal(t, single, states[i], "batch[%d] for %s should equal GetAdState", i, adCid)
	}
}

func TestGetAdStatesOrderAndDedup(t *testing.T) {
	te := setupTestEnv(t, false)
	publisher := te.pubHost.ID()

	adA := random.Cids(1)[0]
	adB := random.Cids(1)[0]
	adC := random.Cids(1)[0]

	require.NoError(t, te.ingester.MarkAdProcessed(publisher, adA))
	require.NoError(t, te.ingester.MarkAdSkipped(publisher, adB, "skip B", false))
	require.NoError(t, te.ingester.markAdUnprocessed(adC, true))

	shuffled := []cid.Cid{adC, adA, adB, adA, adC}
	states, err := te.ingester.GetAdStates(t.Context(), shuffled)
	require.NoError(t, err)
	require.Len(t, states, 5)

	for i, adCid := range shuffled {
		single, err := te.ingester.GetAdState(t.Context(), adCid)
		require.NoError(t, err)
		require.Equal(t, single, states[i])
	}
}

func TestGetAdStatesFrozen(t *testing.T) {
	te := setupTestEnv(t, false)
	publisher := te.pubHost.ID()

	ad := random.Cids(1)[0]
	require.NoError(t, te.ingester.markAdProcessed(publisher, ad, true, false))

	states, err := te.ingester.GetAdStates(t.Context(), []cid.Cid{ad})
	require.NoError(t, err)
	require.Len(t, states, 1)
	require.True(t, states[0].Frozen)
	require.False(t, states[0].Indexed())

	single, err := te.ingester.GetAdState(t.Context(), ad)
	require.NoError(t, err)
	require.Equal(t, single, states[0])
}

func TestGetAdStatesEmpty(t *testing.T) {
	te := setupTestEnv(t, false)

	states, err := te.ingester.GetAdStates(t.Context(), nil)
	require.NoError(t, err)
	require.NotNil(t, states)
	require.Len(t, states, 0)

	states, err = te.ingester.GetAdStates(t.Context(), []cid.Cid{})
	require.NoError(t, err)
	require.NotNil(t, states)
	require.Len(t, states, 0)
}

func TestGetAdStatesErrorNoPartial(t *testing.T) {
	te := setupTestEnv(t, false)

	badAd := random.Cids(1)[0]
	require.NoError(t, te.ingester.ds.Put(t.Context(), datastore.NewKey(adProcessedPrefix+badAd.String()), []byte{}))

	goodAd := random.Cids(1)[0]
	states, err := te.ingester.GetAdStates(t.Context(), []cid.Cid{goodAd, badAd})
	require.Error(t, err)
	require.Nil(t, states)
	require.Contains(t, err.Error(), badAd.String())
}

// blockingMirrorFilestore wraps a filestore and blocks Get for one CAR path.
// Used to stall ad processing inside mirror.read without holding any dagsync mutex.
type blockingMirrorFilestore struct {
	filestore.Interface
	blockerReadPath     string
	releaseReadBlockade chan struct{}
}

func (b *blockingMirrorFilestore) Get(ctx context.Context, path string) (*filestore.File, io.ReadCloser, error) {
	if path == b.blockerReadPath {
		<-b.releaseReadBlockade
	}
	return b.Interface.Get(ctx, path)
}

func listCarFiles(t *testing.T, dir, suffix string) []string {
	t.Helper()
	var paths []string
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), suffix) {
			paths = append(paths, path)
		}
		return nil
	})
	require.NoError(t, err)
	return paths
}

func fileSizes(t *testing.T, paths []string) map[string]int64 {
	t.Helper()
	out := make(map[string]int64, len(paths))
	for _, p := range paths {
		info, err := os.Stat(p)
		require.NoError(t, err)
		out[p] = info.Size()
	}
	return out
}

func truncateCarFiles(t *testing.T, paths []string) {
	t.Helper()
	for _, path := range paths {
		info, err := os.Stat(path)
		require.NoError(t, err)
		keep := info.Size() / 2
		require.Greater(t, keep, int64(0), path)
		require.NoError(t, os.Truncate(path, keep))
	}
}

var (
	registerCarUnusableViewOnce sync.Once
	carUnusableViewRegisterErr  error
)

func requireCarUnusableView(t *testing.T) {
	t.Helper()
	registerCarUnusableViewOnce.Do(func() {
		carUnusableViewRegisterErr = view.Register(metrics.CarMirrorUnusableView)
	})
	require.NoError(t, carUnusableViewRegisterErr)
}

func carUnusableMetricCount(t *testing.T, source, location, reason string) int64 {
	t.Helper()
	requireCarUnusableView(t)
	rows, err := view.RetrieveData(metrics.CarMirrorUnusableCount.Name())
	require.NoError(t, err)
	var total int64
	for _, row := range rows {
		if !carUnusableRowMatches(row, source, location, reason) {
			continue
		}
		data, ok := row.Data.(*view.CountData)
		require.True(t, ok)
		total += data.Value
	}
	return total
}

func carUnusableRowMatches(row *view.Row, source, location, reason string) bool {
	for _, tag := range row.Tags {
		switch tag.Key.Name() {
		case metrics.AdSource.Name():
			if source != "" && tag.Value != source {
				return false
			}
		case metrics.Location.Name():
			if location != "" && tag.Value != location {
				return false
			}
		case metrics.ErrKind.Name():
			if reason != "" && tag.Value != reason {
				return false
			}
		}
	}
	return true
}

func copyDirContents(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
	require.NoError(t, err)
}

type carBlob struct {
	cid  cid.Cid
	data []byte
}

func readCarBlobs(t *testing.T, path string) ([]cid.Cid, []carBlob) {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	cbr, err := car.NewBlockReader(f)
	require.NoError(t, err)
	var blobs []carBlob
	for {
		blk, err := cbr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		blobs = append(blobs, carBlob{cid: blk.Cid(), data: blk.RawData()})
	}
	return cbr.Roots, blobs
}

func writeCarBlobs(t *testing.T, path string, roots []cid.Cid, blobs []carBlob) {
	t.Helper()
	f, err := os.Create(path)
	require.NoError(t, err)
	carStore, err := carstorage.NewWritable(f, roots)
	require.NoError(t, err)
	for _, b := range blobs {
		require.NoError(t, carStore.Put(t.Context(), b.cid.KeyString(), b.data))
	}
	require.NoError(t, carStore.Finalize())
	require.NoError(t, f.Close())
}

func carTestEntryBuilders() []typehelpers.EntryBuilder {
	return []typehelpers.EntryBuilder{
		typehelpers.RandomEntryChunkBuilder{ChunkCount: carTestChunkCount, EntriesPerChunk: carTestEntriesPerChunk, Seed: 1},
		typehelpers.RandomEntryChunkBuilder{ChunkCount: carTestChunkCount, EntriesPerChunk: carTestEntriesPerChunk, Seed: 1},
		typehelpers.RandomEntryChunkBuilder{ChunkCount: carTestChunkCount, EntriesPerChunk: carTestEntriesPerChunk, Seed: 2},
	}
}

func requireCompleteCar(t *testing.T, te *testEnv, adCid, entriesCid cid.Cid) {
	t.Helper()
	adBlock, _, err := te.ingester.mirror.readMain(t.Context(), adCid, false)
	require.NoError(t, err)
	defer adBlock.Close()
	require.NotNil(t, adBlock.Entries)

	count := 0
	expected := entriesCid
	for ent := range adBlock.Entries {
		require.NoError(t, ent.Err)
		require.Equal(t, expected, ent.Cid)
		chunk, err := ent.EntryChunk()
		require.NoError(t, err)
		count++
		if chunk.Next == nil {
			expected = cid.Undef
		} else {
			expected = chunk.Next.(cidlink.Link).Cid
		}
	}
	require.Equal(t, cid.Undef, expected, "CAR is missing remaining entries")
	require.Equal(t, carTestChunkCount, count)
}
