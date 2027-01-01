# purescript-cluster

Dynamo-style membership for a small group of storage nodes running PureScript on Bun.
The library binds UDP and TCP on one port and uses [Protobuf](cluster.proto) for both.
It owns the sockets. The host supplies a durable membership store and calls `gossip`
on a timer. Placement, replication and data migration belong to the storage service.

Use a trusted private network. The wire protocol has no encryption or peer
authentication. Restrict both ports to trusted peers or use an authenticated
network tunnel. Cluster IDs and probe nonces check routing and correlate replies.
A peer with access can submit membership changes.

## Use from Spago

Add `dynamo-cluster` to the package dependencies. Copy the pinned `protobuf`
entry from [spago.yaml](spago.yaml) to `workspace.extraPackages` and add the
following entry there. Replace the placeholder with the desired commit.
Consumers need no code generation step.

```yaml
dynamo-cluster:
  git: https://github.com/tellnobody1/purescript-cluster.git
  ref: <commit SHA>
```

## Run a node

This loopback example keeps one record per member ID in memory. Use a durable
store in a deployment. The example imports `aff`, `effect`,
`foldable-traversable`, `ordered-collections`, `prelude`, `refs` and `tailrec`
in addition to `dynamo-cluster`.

```purescript
module Example where

import Prelude
import Cluster as Cluster
import Control.Monad.Rec.Class (Step(..), forever, tailRecM)
import Data.Foldable (foldl)
import Data.Map as Map
import Data.Map.Internal (MapIterStep(..), stepAsc, toMapIter)
import Effect (Effect)
import Effect.Aff (Aff, Milliseconds(..), bracket, delay)
import Effect.Class (liftEffect)
import Effect.Ref as Ref

memoryStore :: Effect Cluster.Storage
memoryStore = do
  rows <- Ref.new Map.empty
  let upsert table change = Map.insert change.id change table
      load emit = do
        let step cursor = case stepAsc cursor of
              IterDone -> pure (Done unit)
              IterNext _ entry next -> emit entry $> Loop next
        Ref.read rows >>= tailRecM step <<< toMapIter
  pure
    { load
    , save: \changes -> Ref.modify_ (\table -> foldl upsert table changes) rows
    }

options :: Effect Cluster.Config
options = do
  storage <- memoryStore
  pure
    { clusterId: "local"
    , nodeId: "b"
    , host: "127.0.0.1"
    , port: 7947
    , seeds: [ { id: "a", host: "127.0.0.1", port: 7946 } ]
    , storage
    }

admitB :: Cluster.Cluster -> Effect Unit
admitB cluster = Cluster.join cluster { id: "b", host: "127.0.0.1", port: 7947 }

run :: Cluster.Config -> Aff Unit
run config = bracket (Cluster.open config) (liftEffect <<< Cluster.close) \cluster ->
  forever do
    Cluster.gossip cluster
    delay (Milliseconds 1000.0)
```

1. Give each node its own stable ID and the same cluster ID. Use 1–96 ASCII
   letters, digits, dots, underscores or hyphens. Bind an IP literal and allow
   both UDP and TCP on that port. Bind port zero in tests and read the chosen
   number with `Cluster.port cluster`.
2. Configure at least one path to a common seed. Seeds are contact addresses.
   Opening a node enrolls neither the node nor its seeds. Advertise reachable
   IPv4 or IPv6 literals and ports 1–65535, using a common address family.
   If the TCP exchange fails, the node tries a different configured seed
   address for the same ID, provided the peer is still current. Local storage
   errors propagate to the caller of `gossip` and skip this retry.
3. Explicitly join each member once, including the first node. For example,
   call `admitB` on A. A later join can change an endpoint or undo a removal,
   so keep membership administration separate from process startup.
4. Call `Cluster.remove cluster "b"` after arranging data migration. A seed
   remains a gossip contact after removal so separated peers can reconcile.
   Remove obsolete seeds from configuration when decommissioning them.

## What happens on a tick

Both transports start with the next ID after the local node and wrap around
in sorted order. They advance independently so every peer gets a TCP sync
even when the number of peers divides the sync interval.

- **UDP** probes one peer in ID order. A probe and its acknowledgment carry up to
  1,200 bytes each, including any recent changes. The queue retains at most
  256 distinct changes. A newer change replaces its predecessor. Each change
  rotates through up to three sends. The sender retries a missed acknowledgment
  once after 350 ms and waits another 350 ms before marking the peer unreachable.
  If neither send was queued locally, the previous health hint is preserved.
- **TCP** starts on the first tick with a peer. Until the first successful
  exchange, each failure schedules another attempt in one to four active ticks,
  chosen at random. After that, incremental synchronization runs every
  30 active ticks to repair lost, displaced or expired deltas.

When both are due, they run concurrently. The node commits each TCP batch
as it arrives, then merges the UDP reply separately when both finish. If
another operation replaces a peer during the round, the node discards that
peer's remaining replies. A rejoin learned through the same TCP exchange
can still be followed by more batches. UDP health applies only to the
probed endpoint.
Overlapping ticks are skipped. Either transport can make progress when the
other is unavailable. Closing the cluster stops both listeners and interrupts
an outstanding tick.

`Cluster.members cluster` returns active members in stable ID order. Each
entry has `id`, `host`, `port` and `reachability`. Use the full set for placement.
Remote reachability starts at `Unknown` and follows local UDP outcomes
(`Reachable` or `Unreachable`). This hint may be a cycle old. It resets on
restart and never changes ownership.

## TCP synchronization

Each node creates a random generation ID on startup. Restored records start at
sequence zero. Each winning change from an administrator, UDP or TCP advances
the local sequence. Only the latest change per ID since startup is indexed.
Per-member revisions still resolve conflicts independently of this sequence.

1. The initiator sends a `SyncHeader` and the other node replies with its
   own header. Each identifies the cluster, sender and recipient and advertises
   two cursors. The `watermark` gives the generation and sequence of the
   sender's immutable view at handshake time. The optional `received` cursor
   identifies the last completed stream from that peer.
2. The initiator sends zero or more nonempty `SyncBatch` messages in increasing
   member ID order, including removals. A zero-length frame ends the upload.
3. The other node then sends its batches and end marker over the same connection.
   Both sides use the views captured with their headers. Concurrent changes
   after those watermarks remain eligible for the next exchange.

With a matching generation, each sender selects only records newer than the
peer's cursor. It skips changes supplied by that same peer generation over TCP.
If both nodes learned the same change through UDP or another peer, both can
send it once. The merge skips redundant writes.

Equal cursors need no scan or record batches. Selecting a delta scans the
IDs modified since startup. A missing cursor or generation mismatch triggers
a full transfer in that direction. Cursors live in memory, so the first
exchange after a restart transfers both tables.

Every frame starts with a four-byte big-endian payload length. Each payload
is at most 64 KiB. There is no byte limit on the complete membership.
The sender walks an immutable view one batch at a time and pauses when the
socket's write buffer fills. The receiver validates a whole batch, compares
its records with the latest local membership and atomically saves only the
winning changes. They become visible and eligible for gossip immediately
after the save. The receiver keeps the last ID to check ordering across
batches, without accumulating changes for the whole stream.

Each receiver advances its cursor only at the end marker for that direction.
A disconnect, malformed batch or failed save leaves earlier batches committed
and the interrupted direction's cursor unchanged. The next exchange retries
from the previous cursor and skips writes for records already up to date.

Each listener admits up to 16 concurrent exchanges. Connections close after
10 seconds of inactivity or two minutes in total. All peers must use the
cursor protocol. Upgrade the cluster together.

## Persistence and conflicts

Bind `Cluster.Storage` to one cluster ID and local node ID. The host is
responsible for that identity binding, data integrity and atomic writes. If
nodes share a database, key records by `(clusterId, localNodeId, change.id)`.

- `load :: (Change -> Effect Unit) -> Effect Unit` runs once before either
  socket opens. Scan the store with a cursor or bounded pages. Call the callback
  synchronously once per member ID with its latest record, including removals,
  in any order. An empty store makes no calls. Finish the scan before returning
  and discard the callback. Throw on a read failure or identity mismatch.
  Propagate callback errors so a duplicate ID, invalid record or revision outside
  the integer range 1–4294967295 stops the scan and aborts startup.
- `save :: Array Change -> Effect Unit` receives only changed records, once
  per nonempty batch. In one synchronous transaction, insert or replace each
  supplied record and leave all other rows intact. Roll back and throw if
  any write fails. The library publishes and gossips changes only after
  `save` succeeds. A failed inbound write aborts the exchange.

Startup builds the in-memory membership and contact maps in one pass, without
buffering a separate array of records.

Each `Cluster.Change` contains `id`, `host`, `port`, `revision` and `removed`.
Persist a removal as a record with `removed = true`, an empty host and port
zero. Never reenter the cluster from a storage callback. Reachability changes
and repeated updates produce no writes.

Each explicit change advances a per-ID revision. The highest revision wins.
IPv6 addresses are normalized before comparison. Repeating the same join or
removal leaves the revision unchanged. For equal revisions, removal wins,
followed by the greater host string and then the greater port.
The library keeps removal records indefinitely so stale peers cannot
resurrect old membership. Rejoin through a peer that has seen the removal.
Sequence changes to the same ID and wait for convergence before relying on their
order. The protocol provides eventual convergence without a cluster-wide commit.

## Develop

Use Bun 1.5 and protoc 37 or newer. `make build` installs the pinned tools and
compiles the library. `make test` checks the codecs against protoc and runs the
normal and optimized PureScript builds on ephemeral loopback ports. See
[the loopback tests](test/Loopback.purs) for recovery and shutdown examples.
