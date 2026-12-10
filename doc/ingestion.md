# Ingestion

This document explains how advertisement ingestion is currently implemented in
storetheindex. It is derived from the source code and must be kept in sync with
it. If you change ingestion behavior, or notice that this document disagrees
with the code, update this document (the source code is always the source of
truth).

Primary code:

- [`internal/ingest/ingest.go`](../internal/ingest/ingest.go) - Ingester, workers, ad-chain processing.
- [`internal/ingest/linksystem.go`](../internal/ingest/linksystem.go) - link system, advertisement verification, entry/HAMT/CAR ingestion, indexing.
- [`internal/ingest/mirror.go`](../internal/ingest/mirror.go) - CAR mirror read/write.
- [`internal/ingest/error.go`](../internal/ingest/error.go) - `adIngestError` classification.
- [`server/ingest/server.go`](../server/ingest/server.go) - `/announce` and `/register` HTTP endpoints.
- [`internal/registry/registry.go`](../internal/registry/registry.go) - provider registry, sync scheduling, sync status.
- [`config/ingest.go`](../config/ingest.go) - ingestion configuration.

## What ingestion does

An IPNI provider publishes a chain of signed **advertisements**. Each
advertisement references the previous one (`PreviousID`), forming a linked
list from newest (head) to oldest. Each advertisement either:

- adds content: carries a `ContextID`, `Metadata`, and an `Entries` link to a
  set of multihashes, or
- removes content: `IsRm` set for a `ContextID`, or
- updates metadata / provider addresses only (no entries).

The `Entries` link points to either:

- a chain of **EntryChunk** nodes (each holding a batch of multihashes and a
  `Next` link), or
- a **HAMT** (hash array mapped trie) whose keys are multihashes.

Ingestion is the process of discovering the ad chain, downloading the
advertisements and their entries, and writing the `multihash -> (provider,
contextID, metadata)` mappings into the indexer core value store so they can be
queried by the find API.

Synchronization of the DAGs (ad chain and entries) is done by the `dagsync`
package from `go-libipni` via a `dagsync.Subscriber`. storetheindex plugs its
own IPLD link system and block hook into the subscriber.

## Key components

```mermaid
graph TD
  pub["Provider / Publisher"]
  subgraph indexer [storetheindex daemon]
    ingsrv["ingest HTTP server<br/>/announce, /register"]
    sub["dagsync.Subscriber<br/>(go-libipni)"]
    ing["Ingester"]
    workers["ingest workers"]
    reg["Registry<br/>(providers, sync status)"]
    ls["link system<br/>verify + store"]
    core["indexer core<br/>(go-indexer-core value store)"]
    mirror["CAR mirror<br/>(optional)"]
  end

  pub -->|"HTTP announce"| ingsrv
  pub -.->|"gossipsub announce (deprecated)"| sub
  ingsrv -->|"Announce"| ing
  ing --> sub
  sub -->|"fetch ads + entries"| pub
  sub --> ls
  ls --> core
  sub -->|"SyncFinished"| workers
  workers --> ing
  ing --> reg
  ing --> mirror
  ing --> core
```

- **Ingester** (`internal/ingest`): owns the subscriber, the worker pool, and
  the ad-chain processing logic. Constructed by `NewIngester`.
- **dagsync.Subscriber**: handles announce reception (direct HTTP via the
  ingest server; gossipsub subscription is still wired but deprecated), traverses
  and fetches DAGs over the ipni-sync (HTTP/libp2p) protocol, and emits
  `SyncFinished` events. Configured in `NewIngester`.
- **Registry** (`internal/registry`): tracks known providers, the allow/publish
  policy, freeze state, the auto-sync channel, and live sync status per
  publisher.
- **link system** (`mkLinkSystem` in `linksystem.go`): the IPLD storage
  read/write openers used by the subscriber. The write opener verifies
  advertisement signatures before storing and attributes downloaded bytes to
  the sync status.
- **indexer core** (`go-indexer-core` engine): the value store that holds the
  actual `multihash -> value` mappings and answers finds.
- **CAR mirror** (optional): stores advertisement + entry data as CAR files in
  a filestore (local, S3, or HTTP). `Main` is used for read and write (gated by
  `MainMode`: `read` / `write` / `readwrite`); optional `External` is a list of
  independent read sources raced in parallel after a Main miss or unusable Main
  CAR (or as the sole sources when Main read is off). Ingest prefers Main,
  especially on resync. A CAR is indexed only when it contains exactly the
  advertisement's entries chain in `Next` order, with each CID matching its
  bytes. Truncated, empty, reordered, extra, unrelated, or hash-mismatched
  CARs fall through to the next source, and a writable Main is rewritten from
  External or the publisher. The first successful External retrieval wins;
  404s and errors are misses.

## Entry points that trigger ingestion

1. **Direct HTTP announce** (supported): `PUT /announce` (and
   `/ingest/announce`) on the ingest server. The body is decoded by
   `httpserver.DecodeAnnounceMessage`: JSON when `Content-Type` is
   `application/json` (parameters such as charset are ignored), otherwise CBOR,
   with a 1 MiB size cap. `Server.announce`
   validates the peer against the registry allow policy, skips if the announced
   CID equals the current latest sync, and calls `Ingester.Announce`, which
   forwards to `subscriber.Announce`. In assigner deployments, publishers send
   HTTP announces (same decode path) to the assigner, which forwards them to
   configured ingest URLs and/or the assigned indexer.
2. **Gossipsub announce** (deprecated): the subscriber can still be configured
   with `dagsync.RecvAnnounce(cfg.PubSubTopic, ...)` to receive announce
   messages from a libp2p gossipsub topic. This path remains in the code for
   backward compatibility but is no longer the recommended way to deliver
   announcements. New deployments should use HTTP announces instead.
   Announcements received over pubsub are filtered by `reg.Allowed` and,
   optionally, by IP filtering.
3. **Auto-sync**: the registry emits `ProviderInfo` values on `SyncChan()` (for
   example on poll or handoff). `Ingester.autoSync` consumes these and starts a
   sync via `subscriber.SyncAdChain`.
4. **Explicit sync**: `Ingester.Sync` (invoked by admin API) syncs a specific
   provider, optionally with a depth limit and/or `resync`.

All of these ultimately drive the same `dagsync.Subscriber` and result in a
`SyncFinished` event that the workers process.

## Phase 1: Ad-chain sync ("scanning")

When a sync starts, the subscriber walks the advertisement chain from the head
toward the last-known-synced ad (the stop node), or until the configured depth
limit is reached.

dagsync sets the stop node to the head of a chain as soon as the chain is
fetched, before it is processed. The ingester keeps it at the publisher's
newest processed ad (`/sync/<publisherID>`), so that a chain whose head ad
failed to process is fetched again:

- Auto-sync and explicit sync (without `resync`) set the stop node before
  they fetch (`Ingester.setSyncStop`).
- After a chain whose head ad is not processed, the worker sets it again
  (`Ingester.resetSyncStop`), before it releases the publisher's sync gate
  (`UnblockSync`). This covers syncs started by announces. An announce that
  dagsync reads while the chain is still being processed sees the chain's
  head as its stop node and fetches nothing. The next poll or announce after
  the reset fetches the chain again.
- When no ad of the publisher is processed yet, dagsync's stop node is
  removed, so the next sync is a first sync again, limited by
  `FirstSyncDepth`.

In a chain with ads of several providers, an older ad can fail while the head
is processed. `/sync` then already points past the failed ad, so that ad is
not fetched again (see
[#2801](https://github.com/ipni/storetheindex/issues/2801)).

The walk is **segmented**: `dagsync.SegmentDepthLimit(cfg.SyncSegmentDepthLimit)`
(default 2000) splits the traversal into segments. For each block (ad) visited,
the subscriber invokes storetheindex's block hook,
`Ingester.generalDagsyncBlockHook` (`ingest.go`):

- It loads the advertisement (`loadAd`). If loading fails, it fails the sync.
- It records scanning progress via `RecordAdScanned` and
  logs every `adsScannedLogInterval` (100) ads.
- It sets the next CID to sync from `ad.PreviousID` (or `cid.Undef` at the
  chain start), which tells the segmented sync where to continue.
- If the current ad is already marked as processed in `/adProcessed/`,
  the segmented sync terminates early instead of continuing into older
  segments.

Important: dagsync collects the CIDs of a segment during the IPLD traversal and
calls the block hook for each **after** the segment's fetch completes (see
`walkFetch` in `go-libipni/dagsync/ipnisync/sync.go`). So scanning progress
advances in bursts at segment boundaries, not strictly per network round-trip.

During entry sync (Phase 3 below), the general block hook is overridden with a
`dagsync.ScopedBlockHook` so entry chunks are handled differently from
advertisements.

Advertisement blocks are stored via the link system write opener
(`mkLinkSystem`), which:

1. decodes the node,
2. if it is an advertisement, calls `verifyAdvertisement` (schema validation +
   signature verification); a bad signature, or a signer that is neither the
   provider nor a publisher the policy allows for it, aborts the exchange.
   Each signature check increments `ingest/adsigner`
   (`storetheindex_ingest_adsigner`) tagged with `signer`: `provider` (signed
   by the provider), `allowed_publisher` (signed by another key the policy
   allows), `not_allowed` (rejected), `invalid` (the signature does not
   verify; rejected) or `bad_provider` (the provider is not a valid peer ID,
   so the signer cannot be checked against it; rejected before the signature
   is checked). It counts checks, not distinct ads: an ad fetched again is
   counted again,
3. attributes downloaded bytes to the publisher's sync status if a byte counter
   is present in the context,
4. writes the block to the temporary datastore (`dsTmp`).

When the walk completes, the subscriber emits a `dagsync.SyncFinished` event
carrying the head CID, publisher peer ID, and the count of ads synced.

## Phase 2: Worker dispatch and chain collection

`SyncFinished` events are delivered on the channel returned by
`sub.OnSyncFinished()`. A pool of `ingestWorker` goroutines
(`cfg.IngestWorkerCount`, resizable via `RunWorkers`) reads these events.

```mermaid
sequenceDiagram
  participant Sub as dagsync.Subscriber
  participant W as ingestWorker
  participant P as processRawAdChain
  participant WL as ingestAdChain
  participant Core as indexer core

  Sub->>W: SyncFinished{head, publisher, count}
  W->>W: putNextSyncFin (dedupe per publisher)
  W->>P: for each queued syncFin
  P->>P: collectAdChain: walk chain head->old
  P->>WL: unprocessed ads of the chain
  WL->>WL: iterate ads oldest->newest, claim each run's provider, stop at first transient error
  WL->>Core: ingestAd -> index multihashes
  WL-->>Sub: adProcessedEvent (per ad, except the head)
  P-->>Sub: terminal adProcessedEvent (chain head, error if any)
```

Per publisher, only one chain is processed at a time. `putNextSyncFin` /
`getNextSyncFin` maintain a per-publisher slot in `syncInProgress`: if a chain
is already being processed for a publisher, the new event replaces the queued
one, and the active worker keeps draining until the slot is empty.

`processRawAdChain` (`ingest.go`):

1. `collectAdChain` walks the just-synced chain from head to older ads, loading
   each ad from the datastore. It stops when it reaches an already-processed ad
   (which guarantees all older ads are already processed).
   - An ad that is not in the datastore ends the walk, and the ads collected
     so far are ingested: a depth-limited sync ends at an ad whose previous ad
     was not fetched. An ad that matches its CID but does not decode as an ad
     ends the walk too, though the sync's block hook already refuses such a
     block when it is fetched.
   - Every ad is checked against its CID when it is loaded. An ad changed in
     the datastore after it was stored, whether it still decodes or not, is
     deleted and fails the chain (`errCorruptBlock`), so the next sync fetches
     it from the publisher again.
   - Any other error while reading an ad, such as a datastore error, and an
     error while reading an ad's processed marker or writing the unprocessed
     marker of an ad that has none stop the chain before any ad is ingested,
     so a later sync walks the whole chain again.
   - An ad whose provider ID cannot be decoded is skipped and never marked.
     The ingester's link system already refuses such an ad when the sync
     stores it.
2. Tracks removals per provider: an ad with `IsRm` records its (provider,
   `ContextID`), and ads older than it in the chain with the same provider and
   `ContextID` are marked `skip`. A removal deletes only its own provider's
   context, so ads of other providers with the same `ContextID` are ingested.
3. Records remove/non-remove ad-count metrics.
4. Calls `ingestAdChain` with all the unprocessed ads.
5. Sends exactly one terminal `adProcessedEvent` on every return, with
   `headAdCid` set to the chain head and the chain's error, if any. On an error
   its `adCid` is the ad that failed. An explicit `Sync` waits for this event,
   so it returns even when no ad of the chain was ingested. It is the only
   event that names the head as its `adCid`: the per-ad events leave out the
   head, so a chain never sends a second event for it. A `Sync` can still
   receive the terminal event of another chain of the same head, when that
   event is sent after the `Sync` registers its listener and before its own
   chain's. That chain may have been running when the `Sync` started, may
   start from an announce or auto-sync before the `Sync`'s fetch takes the
   publisher's sync gate, or may belong to an earlier `Sync` that returned
   early.
6. When the chain stops on an error and was not canceled, records the error
   (`recordChainError`) as the last error of every registered provider with
   an ad the chain did not ingest: the failed ad and the newer ones. A
   provider whose ads were all ingested before the failure keeps no error.
   When none of those providers is registered, for example when the walk
   failed before collecting any ad, the error goes to a registered provider
   of the publisher (`ProviderByPublisher`). The error names the failed ad
   and hides the details of an internal error. The poller syncs a provider
   with a last error even after recent contact, and polling a provider syncs
   its publisher, so the chain is synced again. A publisher with no
   registered provider yet is synced again by its next announce or an
   explicit `Sync`. A successful ad clears its provider's last error after
   its marker is written.

## Phase 3: Processing ads and ingesting entries

`ingestAdChain` processes the chain's ads **oldest to newest**, in chain order
across all providers (iterating the slice backwards). It stops the whole chain
at the first transient error, including a failed write of an ad's processed or
skipped marker, so an ad is never marked processed while an older ad of the
same chain that the walk reached is not. The walk ends early only at an ad
that is not in the datastore, as at the end of a depth-limited sync, or that
does not decode, and the older ads are then left unprocessed.

Before the loop it marks each provider of the chain as seen (`reg.Saw`). A
run of consecutive ads of one provider is ingested while that provider is
claimed in `providersBusy`. The chain releases the provider before it claims
the next one, so it never waits for a provider while it holds another. When
it first claims a provider and the mirror is writable, it writes that
provider's head: its newest ad in the chain. If the provider is busy
ingesting another chain (the same provider published by another publisher),
the chain waits at the first ad of that run, holding no claim, until the
other chain releases the provider, for up to 1 minute. If the wait ends
first, the chain stops there, and the ads before it stay processed. The
chain's error is recorded as the providers' last error, so the poller syncs the
publisher again on its next round, as does the publisher's next announce.

For each ad:

- Skips ads already processed, or ads marked `skip` (deleted later in the
  chain) - the latter are still marked processed.
- Updates sync status (`SetCurrentAd`).
- Calls `ingestAd`. It loads the ad from the datastore again, and any failure
  to load it is an `indexerErr`: the chain stops there and is ingested again
  later. If another chain processed the ad meanwhile, the next walk finds it
  marked processed. It then reads the ad's extended providers
  (`adExtendedProviders`) and ignores what the IPNI specification says to
  ignore: extended providers on a removal ad, `Override` on an ad without a
  context ID, a provider record that is not signed by its provider's own key,
  and a provider record with no valid address. A record with an invalid peer
  ID is ignored too. The record of the ad's own provider may be signed by the
  ad's signer, and may omit its addresses, which then come from the ad. The
  rest of the ad is processed as usual. An `ExtendedProvider` whose records
  are all ignored is ignored as a whole, so the registry keeps the extended
  providers it has. An `ExtendedProvider` with no records replaces them: a
  contextual advertisement leaves one context that lists no providers and
  clears the chain-level records and any other contexts, and an advertisement
  with no context ID clears them. Ingest then updates the provider in the
  registry and classifies
  the ad
  (`linksystem.go`):
  - **Removal** (`IsRm`): removes the provider context from the indexer core;
    no entries fetched.
  - **Metadata / address update only** (no entries, or indexer frozen): writes
    the `indexer.Value` (or just updates addresses) without fetching entries.
  - **Content ad with entries**: proceeds to fetch and index entries.

For content ads, entry ingestion chooses a source:

```mermaid
graph TD
  start["ingestAd has entries"] --> mirror{"CAR mirror readable?"}
  mirror -->|yes, complete Main or External CAR| car["ingestEntriesFromCar"]
  mirror -->|"no / miss / incomplete"| probe["SyncOneEntry: fetch first entry"]
  car --> index["indexAdMultihashes -> core"]
  probe --> kind{"HAMT?"}
  kind -->|yes| hamt["ingestHamtFromPublisher"]
  kind -->|no| chunks["ingestEntriesFromPublisher"]
  hamt --> index
  chunks --> index
```

- **CAR mirror** (`ingestEntriesFromCar`): if the mirror is readable, ingest
  tries Main first, then races External readers. Entries are streamed and
  indexed only from a CAR that contains exactly the advertisement's entries
  chain, in `Next` order, with each block CID matching its bytes. This is the
  resync fast path: a usable Main CAR is reused without refetching from the
  publisher. Truncated, empty, reordered, extra, or unrelated blocks are
  an `ErrUnusable` reason and are not treated as success; ingest tries the next
  source (External, then the publisher). Each unusable CAR increments
  `ingest/carmirrorunusable` (`storetheindex_ingest_carmirrorunusable`) tagged
  with `adSource` (`main` or `external`), `location` (filestore identifier), and
  `errKind` (stable values such as `incomplete_entries`, `unexpected_entry`,
  `extra_entries`, `cid_mismatch`, `wrong_root`, `invalid_car`). Missing CARs
  (`fs.ErrNotExist`) are not counted. Only the winner of an `External` race
  is returned to the caller; losing successes are cancelled and their entry
  streams are drained so the CAR readers (and HTTP bodies / files they hold)
  are released. The winner's stream is likewise cancelled and drained if
  ingestion bails out before consuming it fully. After ingest from External or
  the publisher, a writable Main is overwritten with a newly built CAR. A
  usable Main hit is not rewritten.
- **EntryChunk chain** (`ingestEntriesFromPublisher`): the first chunk is
  fetched via `SyncOneEntry` to detect the type, then the remaining chunks are
  synced with `SyncEntries` using a scoped block hook that indexes each
  chunk's multihashes (`indexAdMultihashes`) and deletes the chunk from the
  temp datastore as it goes. An entries block that does not decode in the
  codec of its CID is refused by the link system with `errBadIPLDData`, which
  `entriesSyncError` classifies as `malformedErr`. So is an entries block
  larger than the dagsync block size limit (`ipnisync.DefaultMaxBlockSize`,
  4 MiB), which dagsync refuses with `ipnisync.ErrBlockTooLarge` before it is
  stored, and an entries block that the link system takes for an ad, because
  it has a `Signature` field, but that is not a valid signed ad
  (`errBadAdvert`, `errInvalidAdvertSignature`). `entriesSyncError` takes any
  error that wraps `ipnisync.ErrMalformed`, as all of these do, for
  `malformedErr`. An ad whose signer the policy does not allow
  (`errPublishNotAllowed`) is `malformedErr` too.
  A block the link system takes for an ad cannot be an entry chunk or a HAMT
  node, so a change of policy cannot make a later sync accept it. On the
  advertisement chain itself, `errPublishNotAllowed` stays retryable, since
  the policy can be reloaded. A block that decodes but is not an EntryChunk
  is an `ingestEntryChunkErr`. These skip the ad and leave multihashes from
  earlier chunks indexed. That block is deleted from the temp datastore, as a
  processed chunk is, when the mirror is not writing it. A chunk
  that is gone from the temp datastore when it is loaded
  (`errNotInDatastore`), as when another worker that synced the same chunk
  deleted it, is an `indexerErr`, like a datastore failure, and the ad is
  retried (`entryChunkLoadError`).
- **HAMT** (`ingestHamtFromPublisher`): `hamtKeys` walks down from the root,
  checking each node as it reaches it, and keys (multihashes) are indexed in
  batches of 4096. It syncs each linked node on its own with `SyncEntries` and
  a depth limit of 1, so that a `Next` field in the block is not followed,
  after it has checked the node that links to it. The root's hash algorithm is
  identity, sha2-256 or murmur3, and its bucket size is at least 1; each
  node's bitmap has the root's length, a power of two of at most 8 KiB; the
  bitmap has one bit set per element; each node below the root has at least
  one element; each element is either a link or a bucket of 1 to `bucketSize`
  entries; the hash of each key selects the slots on the path from the root to
  its bucket (`checkHamtKey`); and no node is deeper below the root than
  `EntriesDepthLimit`. Ingest syncs at most
  `EntriesDepthLimit` nodes below the root, as it syncs at most that many
  entry chunks: the keys read before the limit are indexed, and the ad is
  processed. For sha2-256 and murmur3, a link so deep that a key
  below it would need more bits than the hash has (256 and 128) is malformed,
  and the ad is skipped. For identity the hash is the key, and indexing
  ignores a key longer than the longest multihash it accepts, so a link that
  deep is not synced and the walk continues.
  A valid HAMT links to each node from one place, so a link to a node that
  the walk has already synced is malformed, and the ad is skipped. The walk
  keeps the CIDs of the nodes it has synced to find such a link, since the key
  check finds it only at a key below it, and in an identity HAMT whose
  deepest links are skipped the nodes below may hold no keys.
  A HAMT that fails a check skips the ad as `malformedErr`. The batches indexed
  before the failure stay indexed, as the chunks before a bad entry chunk do,
  and the batch in progress is not indexed. A node that is gone from the temp
  datastore when it is loaded (`errNotInDatastore`) is an `indexerErr`, like a
  datastore failure, and the ad is retried (`hamtLoadError`). Each node is
  deleted from the temp datastore as soon as it is loaded, and the root when
  the HAMT is done, so the temp datastore holds one node below the root at a
  time.

### Identity CIDs

Any link the indexer syncs - an ad's `Entries`, a chunk's `Next`, or an ad
CID - may be an identity CID: its multihash digest is the encoded block, so a
small block is embedded in the link. dagsync (`ipnisync.Syncer.fetchBlock`)
takes such a block from the CID instead of requesting it from the publisher,
and stores it through the same write opener as a fetched block. An identity
advertisement is therefore signature-checked like any other, and identity
entry chunks are stored in `dsTmp`, indexed, and written to the CAR mirror like
hashed ones. The CAR writer creates files with go-car's `StoreIdentityCIDs`
option, which stores identity blocks in the file, so a mirror CAR holds the
whole entries chain and a resync can read it.

An identity digest may be at most 128 bytes (`ipnisync.MaxIdentityDigestSize`,
the default limit of boxo's `verifcid`); larger blocks must use a hashed CID.
dagsync refuses an oversized identity CID with `ipnisync.ErrIdentityTooLarge`
before the block is stored.

- During an entries sync, `entriesSyncError` classifies that error as
  `malformedErr`, so an oversized `Entries` or `Next` link skips the ad.
  Multihashes from chunks before that link stay indexed.
- Entries read from a CAR file do not pass through dagsync, so ingest applies
  the same limit with `ipnisync.CheckIdentitySize`: `ingestAd` checks the
  `Entries` link before reading the mirror or the publisher, and
  `ingestCarEntryStream` checks each `Next` link. An oversized link skips the
  ad as `malformedErr` without falling back to the publisher. An oversized
  block in a CAR written by an indexer without the limit is refused the same
  way as one from the publisher.
- A signed advertisement is larger than 128 bytes, so an identity
  advertisement, as the head or anywhere in the chain, fails the ad sync.

In dag-json, the IPNI default codec, 128 bytes holds one sha2-256 multihash
with no `Next` link; in dag-cbor it holds up to three.

`indexAdMultihashes` filters out invalid multihashes, those whose digest is
shorter than `MinimumKeyLength`, and those whose digest is longer than 128
bytes, the limit that the IPNI specification sets (`maxDigestLength`). It
calls the indexer core `Put` with the
`indexer.Value{ProviderID, ContextID, MetadataBytes}`.

After a content ad is processed successfully:

- The ad is marked processed (`markAdProcessed`), writing to `adProcessedPrefix`
  (and `adProcessedFrozenPrefix` when frozen).
- If a writable mirror is configured, the ad is written to a CAR file (or, if
  read from the same mirror, its temp data is cleaned up).
- An `adProcessedEvent` is sent on `inEvents`, which `distributeEvents` fans out
  to any `onAdProcessed` listeners (used by `Sync` to wait for completion),
  for every ad except the chain head, whose event is the chain's terminal
  event (`sendAdProcessed`).

Errors are classified by `adIngestError` (`error.go`). Permanent errors
(decoding, malformed, entry-chunk, content-not-found, and optionally a 500 on
the first entry when `Skip500EntriesError` is set) are logged and skipped.
A skipped ad is marked with `MarkAdSkipped` and is not written to the CAR
mirror. If a writable mirror is configured, the ad's data in `dsTmp` is
removed first (`cleanupAdData`), whether or not any of its entries were indexed,
because marking the ad removes the ad block that lists its entries. The cleanup
follows the entries chain up to the first block that was never stored, such as
a `Next` link the publisher does not have.
Non-permanent errors bail out of the chain (later/older ads are not processed),
set the provider's last error, and record metrics.

## Storage

There are three distinct stores. Two are general-purpose key/value datastores
(`go-datastore`, backed by LevelDB), and one is the indexer core value store
that holds the actual index. They are created in
[`command/daemon.go`](../command/daemon.go) and configured by the `Datastore`
and `Indexer` config sections.

```mermaid
graph TD
  subgraph stores [On-disk stores]
    core["Value store (index)<br/>Indexer.ValueStoreDir, default 'valuestore'<br/>pebble by default"]
    ds["Main datastore (state)<br/>Datastore.Dir, default 'datastore'<br/>LevelDB"]
    dsTmp["Temp datastore (blocks)<br/>Datastore.TmpDir, default 'tmpstore'<br/>LevelDB"]
  end
  ing["Ingester"] -->|"multihash -> value(s)"| core
  ing -->|"sync markers, provider registry"| ds
  ing -->|"raw IPLD blocks during sync"| dsTmp
  find["Find API"] --> core
```

In summary: one store tracks local state, one holds the multihash-to-provider
mapping (the index), and one is a temporary block store used only during a sync.

### 1. Value store (the index)

The write target of ingestion and the read source of the find API. It is the
`go-indexer-core` engine created by `engine.New(valueStore, ...)`. It maps:

```
multihash -> []indexer.Value{ ProviderID, ContextID, MetadataBytes }
```

`indexAdMultihashes` calls `indexer.Put(value, mhs...)` to add mappings, and
removals call `RemoveProviderContext`. The backend is selected by
`Indexer.ValueStoreType`:

- `pebble` (default): local CockroachDB Pebble key-value store at
  `Indexer.ValueStoreDir` (default `valuestore`), tuned in `createValueStore`.
- `dhstore`: remote double-hashed store accessed over HTTP (reader-privacy
  deployments); nothing is stored locally.
- `memory`: in-memory, for testing.
- `relayx`: relayx-backed store.

The core engine may also front the value store with an optional in-memory result
cache (`radixcache`) sized by `Indexer.CacheSize`. How multihashes and values
are physically laid out (for example value/metadata de-duplication by context
ID) is an implementation detail of `go-indexer-core` and the chosen backend, not
of storetheindex.

### 2. Main datastore (`ds`) - local state tracking

A LevelDB datastore (`Datastore.Dir`, default `datastore`). It holds durable
indexer state, not index entries. Contents:

Ingestion markers (`ingest.go`):

- `syncPrefix` (`/sync/<publisherID>`) -> CID bytes of the latest fully
  processed ad for a publisher (`GetLatestSync` / `getLastKnownSync`).
- `adProcessedPrefix` (`/adProcessed/<adCid>`) -> marks an ad state
  (used to stop chain walks and skip re-processing). Value starts with a
  single marker byte: `0` = unprocessed, `1` = processed, `2` = marked for
  resync, `3` = permanently skipped (will not be retried). Processed (`1`)
  and skipped (`3`) markers written by current code are followed by 8
  bytes holding little-endian microseconds since the Unix epoch recording
  when the marker was written (9 bytes total). Legacy records are
  marker-only (1 byte) and have no timestamp. Readers accept trailing
  bytes after the timestamp.
- `adSkipReasonPrefix` (`/adSkipReason/<adCid>`) -> sidecar string stored
  alongside the `3` marker, explaining why the ad was permanently skipped
  (e.g. decoding error, malformed, entry chunk error, content not found).
- `adProcessedFrozenPrefix` (`/adF/<adCid>`) -> marks ads processed while
  frozen, used to roll back on unfreeze (`Unfreeze` / `removeProcessedFrozen`).

Registry state (`internal/registry/registry.go`):

- `/registry/pinfo/<providerID>` -> persisted `ProviderInfo`.
- `/assignments-v2` (and legacy `/assignments-v1`) -> assigner publisher
  assignments.
- sequence numbers used for register/announce replay protection.

Datastore bookkeeping (`command/datastore.go`):

- `/dsInfo/version` -> datastore schema version, migrated by `updateDatastore`.

Values here are small, per-key records (CID bytes, JSON-encoded provider info,
etc.). This store is not frozen-cleared and persists across restarts.

### 3. Temp datastore (`dsTmp`) - synced blocks

A LevelDB datastore (`Datastore.TmpDir`, default `tmpstore`). This is where the
dagsync link system writes blocks during a sync. It is a naive key/value store:

```
key   = CID.String()          (e.g. "baguqee...")
value = raw IPLD block bytes   (the encoded advertisement or entry chunk)
```

Both advertisements and entry-chunk/HAMT blocks are written here by
`mkLinkSystem`'s `StorageWriteOpener` and read back by `loadAd`/`loadNode` via
the read opener. There is no additional structure or index - lookups are by CID
key only. Entries are transient: entry chunks and HAMT nodes are deleted as they
are indexed, and an ad's block is removed once the ad is processed (or moved to
the CAR mirror if one is configured). `Datastore.RemoveTmpAtStart` wipes this
store on startup, and legacy data-transfer FSM records are cleaned up by
`cleanupDTTempData`.

Note: `dsTmp` is described as "temporary persisted data" - it survives a
restart (unless `RemoveTmpAtStart` is set) so an interrupted sync does not have
to refetch already-downloaded blocks, but its contents are expected to be
short-lived and safe to discard.

#### What populates `dsTmp`, and when

- **Phase 1 (ad-chain scanning):** the main source. As the subscriber walks the
  advertisement chain, every fetched advertisement block is written to `dsTmp`
  by `mkLinkSystem`'s `StorageWriteOpener`. `generalDagsyncBlockHook` and
  `processRawAdChain` then read these ads back via `loadAd` (which reads from
  `dsTmp`). An ad's block is removed once the ad is processed (or moved to the
  CAR mirror when one is writable).
- **Phase 3 (entry ingestion), fetching from the publisher:** entry-chunk and
  HAMT node blocks fetched by `SyncOneEntry` / `SyncEntries` flow through
  the same write opener into `dsTmp`. HAMT nodes
  are not mirrored: `hamtKeys` deletes each node below the root as soon as it
  has loaded it, so `dsTmp` holds one of them at a time, and
  `ingestHamtFromPublisher` deletes the root when it is done. Entry chunks
  are deleted as they are indexed in `ingestEntriesFromPublisher` when no
  writable mirror is configured. With a
  writable mirror they stay until the ad is written to the CAR mirror, which
  removes them, or until `cleanupAdData` removes them for a skipped ad.
- **Phase 3, reading from the CAR mirror:** when a readable CAR (Main first,
  then External) has a complete entries chain (`ingestEntriesFromCar`), entries
  are streamed from the CAR file and indexed directly, so entry blocks are
  **not** downloaded into `dsTmp` from the publisher. `dsTmp` is written in
  this path when the data must be re-mirrored onto a writable Main
  (`copyMirrorData`, External source): the first entry chunk and each
  subsequent chunk are put into `dsTmp` (keyed by CID) so the mirror writer can
  build a replacement Main CAR. Incomplete CARs fall through to the next
  source.

In short, `dsTmp` is populated with advertisements during Phase 1 and, during
Phase 3, additionally with entries data - from the publisher in the normal
case, or from an External CAR when re-mirroring onto a writable Main.

## Concurrency model

- `IngestWorkerCount` worker goroutines pull `SyncFinished` events.
- Per publisher: at most one chain is processed at a time (`syncInProgress`).
- Per provider: at most one ingestion at a time across all workers
  (`providersBusy`) - protects against the same provider being published from
  multiple chains. A chain claims one provider at a time, for each run of
  consecutive ads of that provider, and waits for a busy provider without
  holding a claim, so two chains sharing providers cannot deadlock. Each ad's processed marker is checked after the claim, so a chain
  skips the ads another chain with the same ads has already processed.
- `MaxAsyncConcurrency` bounds concurrent async syncs started by announces
  (enforced inside dagsync).
- **Scan/process sequencing:** after a successful ad-chain sync, dagsync blocks
  the next ad-chain sync for that publisher until the ingester calls
  `Subscriber.UnblockSync` after processing the queued `SyncFinished` event(s).
  Entry syncs (`SyncOneEntry`) are not gated. This prevents a new scan from
  contending with entry syncs for the same publisher on dagsync's per-publisher
  `syncMutex`. A failed sync releases the gate inside dagsync, so the worker
  does not call `UnblockSync` for an event that carries an error: by then the
  gate may belong to a later sync.
- `distributeEvents` runs in its own goroutine, fanning ad-processed events out
  to `onAdProcessed` subscribers.

## Frozen mode

When the indexer is frozen (storage near capacity, see
[scaling-design-for-ingest.md](scaling-design-for-ingest.md)), ingestion
continues to process advertisements to keep provider/metadata state current,
but **does not fetch or index entries**. Content ads are treated as
metadata-only updates and ads are additionally recorded under
`adProcessedFrozenPrefix` so ingestion can resume from the right point if the
indexer is later unfrozen. `ingestAdChain` checks for frozen mode before each
ad, so a freeze while a chain is being ingested applies from the next ad.

## Sync status tracking

The ingester keeps a `syncTracker` per publisher (created lazily during
scanning) that records **per-phase** statistics. Each phase has at most one
ongoing run (`Scan`, `Processing`, `Download`) and a bounded history (up to 10
runs, newest first) in `ScanHistory`, `ProcessingHistory`, and `DownloadHistory`.
When a phase finishes, its run is moved directly into the corresponding history
array and cleared from the current slot. Trackers persist after a sync completes
so history remains visible until pruned by newer runs.

- **Scan** - ad-chain traversal. Fields include `AdsScanned`, `HeadAd`,
  `CurrentAd`, `StartTime`, `EndTime`, `Ongoing`, `Elapsed`, and `Error` when
  the scan failed. Started by `RecordAdScanned` (block hook). Ended by
  `EndScan` when a worker has walked the synced chain (`collectAdChain`), with
  the walk's error if it stopped the chain, or right away when the sync fetched
  no ads; when `SyncAdChain` fails; or when the block hook fails a sync.
- **Processing** - applying advertisements. Fields include `AdsProcessed`,
  `AdsTotal`, `AdsLeft`, `CurrentAd`, `ErrorCount`, timing fields, and `Error`
  when processing bailed early. Started by `BeginProcessing` in
  `ingestAdChain`, once per chain. Ended by `EndProcessing` when the chain
  finishes (with an error on cancel or bail-early).
- **Download** - entry data fetch for the current processing run. Fields include
  `BytesDownloaded`, `EntryChunkCount`, `ChunkMultihashCount`,
  `HamtMultihashCount`, `MultihashCount`, timing fields, and `Error` when
  processing ended with an error. The first `SetDownloading` call after
  `BeginProcessing` starts one download run; later calls in the same processing
  run accumulate into that run. Updated via `AddChunk`, `AddHamtMultihashes`,
  and `AddBytes` (link system).

When a new run of a phase starts before the previous one was ended, the
previous run is archived defensively into that phase's history.

This status is exposed on the ingest HTTP API: `GET /sync/status` returns all
publisher statuses; `GET /sync/status/<publisherID>` returns one publisher's
status.

Whether a single advertisement's content is available from this indexer is
exposed on the same ingest HTTP API as `GET /sync/status/ad/<adCid>`. The
endpoint accepts dag-json or dag-cbor CIDs; requests with other codecs return
HTTP 400. If the ingester is not available, the endpoint returns HTTP 503.

A batch variant is available at `POST /sync/status/ad`. The request body is
`{"Ads": ["<cid>", ...]}` and the response is `{"Statuses": [...]}` with
entries returned in the same order as the request. Each status entry has the
same shape as the single-ad response. The batch size limit is 128 CIDs;
requests exceeding the limit return HTTP 400. The request body size limit is
1 MiB. Per-item errors (invalid CID, unsupported codec) are returned as
individual entries with an `Error` field (and `State` omitted), while the
overall response is still HTTP 200; on such error entries, `Indexed` and
`Frozen` carry no meaning since no datastore lookup was performed. A datastore
read failure during batch processing returns HTTP 500 for the entire request,
in contrast to per-item validation errors which return 200. Callers checking a
single advertisement should prefer `GET /sync/status/ad/<adCid>`, because GET
responses are cacheable at the CDN while POST requests always reach the origin.
OPTIONS preflight requests are supported for CORS.

The response includes:

- `Ad` - the requested advertisement CID
- `Indexed` - true only when the ad was fully processed while the indexer was
  not frozen, and is not currently marked for resync
  (`Processed && !Skipped && !Resync && !Frozen` from `AdState`)
- `IndexedTime` - UTC RFC3339 timestamp with microsecond precision of when
  the ad was last marked processed, present only when `Indexed` is true and
  the stored marker includes a timestamp. Ads processed before timestamps
  were stored (legacy 1-byte markers) omit this field.
- `State` - one of `"unknown"`, `"pending"`, `"indexed"`, `"skipped"`, or
  `"resyncing"`:
  - `"unknown"` - the ad is not known to the ingester
  - `"pending"` - the ad is known but not yet fully processed
  - `"indexed"` - the ad was fully processed and entries were indexed; note that
    ads processed before this change was deployed cannot be distinguished from
    skipped ads and will report `indexed` regardless of their actual outcome
  - `"skipped"` - the ad was permanently skipped (malformed, decode error, etc.)
  - `"resyncing"` - the ad is marked for resync (previous processing invalidated)
- `SkipReason` - the skip reason string (truncated to 256 bytes), non-empty only when `State` is `"skipped"`
- `SkippedTime` - UTC RFC3339 timestamp with microsecond precision of when
  the ad was last marked skipped, present only when `State` is `"skipped"`
  and the stored marker includes a timestamp. Legacy 1-byte skipped markers
  omit this field.
- `Frozen` - true when the ad was processed while the indexer was in frozen mode

`Indexed` is false when:

- the ad is unknown / not yet processed
- the ad was processed in frozen mode (provider/metadata updates only; entry
  multihashes were not indexed)
- the ad is marked for resync (previous processing is treated as invalidated
  until the ad is processed again)
- the ad was permanently skipped

`Indexed` distinguishes permanent skips from successful processing: ads
that fail with a permanent error (malformed, decoding, content-not-found, etc.)
are marked with the `3` (skipped) marker and report `Skipped: true`,
`Indexed: false`. Provider identity is not stored per ad and is not returned.

See [`internal/ingest/syncstatus.go`](../internal/ingest/syncstatus.go) for
the tracker. The ingest HTTP handlers marshal tracker snapshots to JSON.

## Advertisement ingestion invariants

From the `Ingester` doc comment (`ingest.go`):

1. If an ad is processed, all older ads (toward the start of the chain) are also
   processed. Given `A <- B <- C`, the indexer is never in a state where `A` and
   `C` are indexed but not `B`.
2. The indexer indexes an ad chain but makes no consistency guarantees across
   multiple concurrent chains for the same provider; whichever chain is learned
   first is applied, then the other.
3. The same ad is never indexed twice, and the indexer is resilient to restarts
   without breaking invariant 1.

## Configuration

Ingestion is configured by the `Ingest` section of the config file
([`config/ingest.go`](../config/ingest.go)). Key options:

- `AdvertisementDepthLimit` - max ads to sync across all segments (default large).
- `EntriesDepthLimit` - max entry chunks to sync across all segments.
- `FirstSyncDepth` - ad-chain depth to sync when no ad of the publisher is
  processed yet (a new publisher, or one whose first chain failed).
- `SyncSegmentDepthLimit` - segment size for segmented sync (default 2000; -1 disables).
- `IngestWorkerCount` - number of ingest worker goroutines (reloadable).
- `MaxAsyncConcurrency` - max concurrent async syncs (requires restart).
- `MinimumKeyLength` - minimum multihash digest length to index.
- `SyncTimeout` - max time for a single sync.
- `HttpSyncTimeout`, `HttpSyncRetryMax`, `HttpSyncRetryWaitMin/Max` - HTTP sync tuning.
- `Skip500EntriesError` - skip ads whose first entry sync returns HTTP 500 (reloadable).
- `AdvertisementMirror` - CAR mirror configuration (`MainMode` + `Main` for
  owned store access, optional `External` array of independent read sources
  raced after a Main miss or unusable Main CAR). Ingest prefers Main and
  indexes a CAR only when the entries chain is complete. Each of `Main` and
  each `External` entry is a store config with its own `Compress` setting
  (`gzip` default). Legacy `Read`/`Write`, `Storage`/`Retrieval`, and
  top-level `Compress` fields in config JSON are converted on load.
- `ResendDirectAnnounce`, `OverwriteMirrorOnResync` (rebuilds of Main from
  External or the publisher always overwrite).
- `PubSubTopic` - gossipsub topic for announce subscription (deprecated; kept
  for backward compatibility).

`SyncSegmentDepthLimit` and most sizing options apply at subscriber creation
(`NewIngester`) and require a daemon restart to change. The reloadable subset is
listed in [config.md](config.md).

## Testing

`IngestTestSuite`
([`internal/ingest/ingest_suite_test.go`](../internal/ingest/ingest_suite_test.go))
tests what ingestion does with the content that a publisher serves. Its
publisher serves an ad chain over HTTP from memory and sends the bytes of
each block exactly as the test put them, so a test can publish malformed
blocks as easily as valid ones. A test builds blocks and ads with the
suite's helpers, syncs, and checks what ingestion did with them. Each way
that ingestion was found to fail on content from a publisher has a test
there.

## Fuzzing

`FuzzIngest`
([`internal/ingest/fuzz_test.go`](../internal/ingest/fuzz_test.go)) ingests an
ad chain built from the fuzz input and served by the publisher of
`IngestTestSuite`. The input is a program that builds blocks of any bytes,
entry chunks, HAMT nodes, lists of links and signed ads, with links between
them, so it can describe malformed blocks, deep or wide DAGs, ad chains, and
extended providers signed by the wrong key. Separate operations build blocks
of up to 8 MiB and entry chunks of up to 65535 valid multihashes, so that
inputs reach the limits on block size and entry count. The test checks
invariants that hold for any input:

- ingestion does not panic and finishes within a minute;
- an accepted ad is processed (indexed or skipped), never retried when a
  retry cannot succeed, except an ad that leaves a new provider with no valid
  address;
- every indexed value comes from an accepted, non-removal ad of the same
  provider and context whose entries hold the multihash, and a removed
  context has nothing indexed;
- every multihash of an ad that is processed and not skipped is indexed,
  unless the ad is a removal or a later ad removed its context, counting the
  multihashes that decode, have a digest of at most 128 bytes, and are no
  deeper below the ad's entries than `EntriesDepthLimit`;
- every indexed multihash has a digest of at most 128 bytes
  (`maxDigestLength`);
- every extended provider in the registry signed for itself, or is the ad's
  provider signed for by the ad's signer;
- no block is fetched beyond `AdvertisementDepthLimit` in the ad chain or
  `EntriesDepthLimit` below an ad's entries.

`go test ./...` runs the seed inputs. This fuzzes for a given time:

```sh
go test ./internal/ingest -run '^$' -fuzz '^FuzzIngest$' -fuzztime 8h
```

A failing input is saved under `internal/ingest/testdata/fuzz/FuzzIngest/`,
where it becomes part of the test's corpus. Fuzzing stops at the first
failure, and each failure is fixed, in ingestion or in the test, before
fuzzing goes on. A failure in ingestion also gets a test in `IngestTestSuite`,
and the corpus keeps an input for each one that the fuzzer found. Ingestion
that does not finish in time panics with the stacks of all goroutines, which
show where it was stuck. An input whose ads hold more than about a million
multihashes in total, counted once for each ad, is skipped: ingestion time
grows with that count, and a publisher that serves many such ads only makes
the indexer do work in proportion to what it serves.

Inputs can make ingestion use a lot of memory and CPU, so run long fuzzing
inside resource bounds, for example by prefixing the command with
`systemd-run --user --scope -p MemoryMax=8G`, or in a container with memory
and CPU limits.

## File map

| File | Responsibility |
| --- | --- |
| `internal/ingest/ingest.go` | Ingester, worker pool, announce/sync entry points, ad-chain collection and processing in chain order, datastore markers, auto-sync, frozen unfreeze. |
| `internal/ingest/linksystem.go` | Link system (verify + store), `ingestAd`, entry/HAMT/CAR ingestion, `indexAdMultihashes`, node decoding helpers. |
| `internal/ingest/mirror.go` | CAR mirror read/write over the filestore. |
| `internal/ingest/error.go` | `adIngestError` states and helpers. |
| `internal/ingest/syncstatus.go` | Live per-publisher sync status tracker. |
| `internal/ingest/ingest_suite_test.go` | `IngestTestSuite`, tests of ingestion against content served by a publisher. |
| `internal/ingest/fuzz_test.go` | `FuzzIngest`, the fuzz test of ad chain and entries ingestion. |
| `server/ingest/server.go` | `/announce`, `/register`, `/sync/status`, `/sync/status/ad/<cid>` (single), and `POST /sync/status/ad` (batch) HTTP handlers. |
| `internal/httpserver/announce.go` | Shared announce body decode (JSON or CBOR) used by ingest and assigner. |
| `internal/registry/registry.go` | Provider registry, policy, freeze, auto-sync channel. |
| `server/find/server.go` | Find HTTP API. |
| `config/ingest.go` | Ingestion configuration and defaults. |
| `config/datastore.go` | Main and temp datastore configuration (dirs, types). |
| `command/datastore.go` | Datastore creation, versioning/migration, temp cleanup. |
| `command/daemon.go` | Wires up value store, main/temp datastores, registry, ingester. |
