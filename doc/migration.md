# Importing an indexer's data

`storetheindex migrate-in` fills a new, empty indexer with the data of an
existing one over HTTP: its providers, the advertisements it has processed
and where it is in each publisher's chain, and its index of multihashes. The
existing indexer keeps running and serving while it is read. When the
import is done, the new indexer starts and continues ingesting from where
the existing one was.

The import reads the data in many parts at once, so it is limited by the
network rather than by one connection, and it can stop and resume: a run
that stops for any reason continues where it stopped when it runs again.

## On the existing indexer

The existing indexer serves its data to the import from a separate port,
behind a token. Turn it on in its config (see
[`Import` in config.md](config.md#import)):

```json
"Import": {
  "ListenAddr": "/ip4/0.0.0.0/tcp/3006",
  "TokenFile": "/secrets/import-token"
}
```

When the indexer's value store is served by relayx, relayx serves its part
of the data on its own port, with the same token:

```sh
relayx serve --delegate pebble ... \
  --importListen 0.0.0.0:3007 --importTokenFile /secrets/import-token
```

The import reads everything from one URL, such as
`https://import.example.org`. Put both ports behind that host name, and
route by path prefix:

| Path prefix | Port |
| --- | --- |
| `/import/v1/kinds/ds/` | the indexer's `Import.ListenAddr` |
| `/import/v1/kinds/vs/` | relayx's `--importListen` |

Requests stream for as long as a part takes, so the route must have no
response timeout, and must not compress or buffer the responses. Keep the
port off the public internet and put TLS in front of it.

While the import runs, the existing indexer must not be frozen, and no
provider may be resynced by hand.

## On the new indexer

Stop every service that uses the new indexer's stores (the indexer, and
relayx when it serves the value store). The stores must be empty, or not
exist yet: wipe the stores of an indexer that has run before. `migrate-in`
refuses a datastore or value store that holds any data, unless an import
into them has started, which it then resumes. Then run:

```sh
storetheindex migrate-in \
  --source-url https://import.example.org \
  --token-file /secrets/import-token \
  --datastore-dir /data/datastore \
  --valuestore-dir /data/valuestore \
  --valuestore-options /config/pebble.options
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--source-url` | — | Base URL of the existing indexer to import from. |
| `--token-file` | — | File holding the token. Whitespace around it is ignored; the token itself is printable ASCII without spaces or line breaks. |
| `--datastore-type` | `levelds` | Type of the new indexer's datastore. |
| `--datastore-dir` | — | Directory of the new indexer's datastore: the same value as `Datastore.Dir` in its config. As in the daemon, `~` is the home directory and a relative path is under the config root (`$STORETHEINDEX_PATH`, or `~/.storetheindex`). |
| `--valuestore-type` | `pebble` | Type of the new indexer's value store. |
| `--valuestore-dir` | — | Directory of the new indexer's value store: the same value as `Indexer.ValueStoreDir` in its config, resolved as `--datastore-dir` is. |
| `--valuestore-options` | — | Options file that the value store is opened with, so that the import writes it the same way. For pebble, its options file. Without it the import uses the options the indexer opens its value store with under the default config, bloom filters included. Pass a file when the store is opened with other options: relayx's `--pebbleOptions` file for a store that relayx serves, or the `OPTIONS-*` file of a store that the indexer opens with non-default `Indexer` settings. |
| `--validate-records` | `true` | After copying, delete the records left behind by data that changed on the existing indexer during the import. It reads every record and can take hours on a large store. With `--validate-records=false` those records stay until a later cleanup; turning it off on a run that resumes part way through the check skips the rest of it. |
| `--status-listen` | `127.0.0.1:3010` | Address of the import's status port (see below). Empty turns it off. |
| `--console-interval` | `30s` | Time between two lines of progress in the log. `0` turns them off. |
| `--workers` | `16` | Parts read at once, from 1. More use more of the network, and load the existing indexer more. |
| `--no-workers` | off | Start with no workers: the import copies nothing until `PUT /migrate/v1/workers` on the status port sets their number (see below). Needs `--status-listen`; not with `--workers`. |
| `--worker-stagger` | `300ms` | Time between the starts of new workers. |
| `--retry-window` | `30m` | How long a part may keep failing, for example while the existing indexer restarts, before the import stops. |
| `--idle-timeout` | `5m` | How long a part may send no data before the import gives up on it and requests it again; the retry window then applies. The existing indexer sends what it has at least every 30 seconds while it finds data, so this only has to cover the longest time it reads without finding any. |
| `--log-level` | `info` | Log level of the import's own logs: its progress lines, warnings and errors. |
| `--log-level-other` | `error` | Log level of every other logger. Without either flag, a `GOLOG_LOG_LEVEL` in the environment sets the levels instead. |
| `--max-key-bytes` | `4096` | Longest key the import accepts, in bytes. A longer key stops the import with an error. It must be at least the existing indexer's `Import.MaxKeyBytes`; raise both if the existing indexer logs that it left out keys that should be copied. |

The command exits with an error when the import stops. Run it again with
the same flags to resume. It exits with no error once the import is done;
running it again then does nothing.

## Watching and steering the import

The status port answers:

- `GET /migrate/v1/status`: each step of the import and whether it is
  pending, running or done, and for the running step its workers, parts
  written and in flight, entries and bytes written, retries, and the error
  of the last part that failed and was retried (`lastRetryError`), which
  shows why parts keep failing, for example a refused token. The progress
  lines in the log show the same.
- `PUT /migrate/v1/workers` with `{"n": 32}`: the number of parts read at
  once, from `0`, which pauses the import between parts, to `1024`. It
  applies to the running step and the steps after it, until the command
  exits. An import started with `--no-workers` waits for this call.
- `GET /metrics`: Prometheus metrics, among them the state of each step
  (`migrate_step_state`: 0 pending, 1 running, 2 done), the number of
  workers, and the requests, bytes and entries received.

The log shows a line of the same progress every `--console-interval`.

The status port has no authentication: anyone who reaches it can pause the
import. Keep it on `127.0.0.1`, as by default, or behind a firewall.

## Starting the new indexer

The new indexer's daemon refuses to start while an import into its
datastore has started and is not done, so that it never runs on part of the
data. Finish the import with `migrate-in` first.

`storetheindex daemon --force-incomplete-migration` starts it anyway, with a
warning. Its data is then incomplete; use it only to inspect the stores. The
flag also starts a daemon whose import state cannot be read.

## What the new indexer holds after the import

The existing indexer keeps ingesting while the import runs, so the copy is
not a snapshot of one moment. The import copies its data in an order that
lets the new indexer catch up by itself:

1. First, for each publisher, the last advertisement that the existing
   indexer has processed. The new indexer continues each publisher's chain
   from there.
2. Then the record of which advertisements were processed or skipped.
   Advertisements processed after step 1 are either in this record, and
   the new indexer does not process them again, or not, and it processes
   them again.
3. Then the provider records.
4. Last, the index itself. It holds the data of every advertisement in
   step 2's record. Changes the existing indexer made while it was copied
   come from advertisements after step 1, which the new indexer ingests
   again once it starts.

Once the new indexer has started and caught up with its publishers, it
holds what the existing indexer holds. Resynced providers are the
exception: do not resync a provider by hand during the import, as the
import does not see every change a resync makes.
