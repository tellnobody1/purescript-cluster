# purescript-cluster

Dynamo-style membership for a small group of storage nodes running PureScript on Bun.
The library binds UDP and TCP on one port and uses [Protobuf](cluster.proto) for both.
It owns the sockets. The host supplies a durable snapshot store and calls `gossip`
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

This loopback example keeps a snapshot in memory. Use a durable store in a
deployment. The example imports `aff`, `effect`, `maybe`, `prelude`, `refs` and
`tailrec` in addition to `dynamo-cluster`.

```purescript
module Example where

import Prelude
import Cluster as Cluster
import Control.Monad.Rec.Class (forever)
import Data.Maybe (Maybe(..))
import Effect (Effect)
import Effect.Aff (Aff, Milliseconds(..), bracket, delay)
import Effect.Class (liftEffect)
import Effect.Ref as Ref

options :: Effect Cluster.Config
options = do
  saved <- Ref.new Nothing
  pure
    { clusterId: "local"
    , nodeId: "b"
    , host: "127.0.0.1"
    , port: 7947
    , seeds: [ { id: "a", host: "127.0.0.1", port: 7946 } ]
    , storage:
        { load: Ref.read saved
        , save: \bytes -> Ref.write (Just bytes) saved
        }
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
   If TCP synchronization at a member's recorded address fails, the node tries
   the configured seed address for that ID when it differs. Only membership
   changes can update the recorded address.
3. Explicitly join each member once, including the first node. For example,
   call `admitB` on A. A later join can change an endpoint or undo a removal,
   so keep membership administration separate from process startup.
4. Call `Cluster.remove cluster "b"` after arranging data migration. A seed
   remains a gossip contact after removal so separated peers can reconcile.
   Remove obsolete seeds from configuration when decommissioning them.

## What happens on a tick

Both transports start with the next ID after the local node and wrap around
in sorted order. They advance independently so every peer gets a full sync
even when the number of peers divides the sync interval.

- **UDP** probes one peer in ID order. A probe and its acknowledgment carry up to
  1,200 bytes each, including any recent changes. The queue retains at most
  256 distinct changes. A newer change replaces its predecessor. Each change
  rotates through up to three sends. The sender retries a missed acknowledgment
  once after 350 ms and waits another 350 ms before marking the peer unreachable.
  If neither send was queued locally, the previous health hint is preserved.
- **TCP** starts on the first tick with a peer. Until the first successful
  exchange, each failure schedules another attempt in one to four active ticks,
  chosen at random. After that, full synchronization runs every 30 active ticks
  to repair lost, displaced or expired deltas.
  Each connection carries one request and one response, each prefixed with a
  four-byte big-endian length. Frames allow up to 4 MiB of payload. The snapshot
  limit reserves 128 bytes for the request envelope. Each side has a three-second
  deadline. The listener accepts up to 16 simultaneous exchanges.

When both are due, they run concurrently. The node waits for both results,
discards replies from peers replaced during the round, and saves the combined
changes once. It applies the UDP result only to the probed endpoint.
Overlapping ticks are skipped. Either transport can make progress when the
other is unavailable. Closing the cluster stops both listeners and interrupts
an outstanding tick.

`Cluster.members cluster` returns active members in stable ID order. Each
entry has `id`, `host`, `port` and `reachability`. Use the full set for placement.
Remote reachability starts at `Unknown` and follows local UDP outcomes
(`Reachable` or `Unreachable`). This hint may be a cycle old. It resets on
restart and never changes ownership.

## Persistence and conflicts

Give each node its own atomic snapshot store. `load` returns `Nothing` on first
use and `Just bytes` on restart. `save` must synchronously replace the snapshot
or throw. Never reenter the cluster from a storage callback. A failed save leaves
the previous view intact. Inbound updates that fail to persist receive no reply.
The store receives a Protobuf `Snapshot` with a CRC32 checksum over the encoded
`State`. Startup rejects invalid checksums, malformed records, mismatched node
or cluster IDs, and unwrapped `State` bytes.

Each explicit change advances a per-ID revision. The highest revision wins.
IPv6 addresses are normalized before comparison. Repeating the same join or
removal leaves the revision unchanged. For equal revisions, removal wins,
followed by the greater host string and then the greater port.
The library keeps removal records indefinitely so stale peers cannot
resurrect old membership. Rejoin through a peer that has seen the removal.
Sequence changes to the same ID and wait for convergence before relying on their
order. The protocol provides eventual convergence without a cluster-wide commit.

**Capacity limit.** The complete merged `State` on every node must fit in
4 MiB minus 128 bytes, including all retained removals. Leave room for changes
made during a partition. Two partitions can each fit individually yet exceed
the limit together. In that case nodes reject the oversized merge and cannot
converge through gossip alone.

## Develop

Use Bun 1.5 and protoc 37 or newer. `make build` installs the pinned tools and
compiles the library. `make test` checks the codecs against protoc and runs the
normal and optimized PureScript builds on ephemeral loopback ports. See
[the loopback tests](test/Loopback.purs) for recovery and shutdown examples.
