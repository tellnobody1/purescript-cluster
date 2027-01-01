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

**Upgrade all peers together.** Adaptive Merkle expansion changes the TCP
handshake and branch messages. Peers using the previous wire format cannot
synchronize over TCP. The UDP heartbeat format, membership storage contract
and public API are unchanged.

## What happens on a tick

Each active tick probes one peer over UDP. A probe and its acknowledgment
carry up to 1,200 bytes each, including any recent changes. The queue retains
at most 256 distinct changes. A newer change replaces its predecessor. Each
change rotates through up to three sends.

The first tick with a peer requests a Merkle root. Until a check succeeds,
the node retries after one to four active ticks, chosen at random. After a
matching root or a successful TCP exchange, checks run every 30 active ticks.

- On an **ordinary tick**, the acknowledgment carries no digest.
- On a **scheduled tick**, the responder applies the probe's changes and
  returns its current 32-byte root digest in the acknowledgment. The caller
  applies the reply's changes before comparing roots. Matching roots complete
  the check without a TCP connection. Different roots trigger TCP repair.
- If no valid acknowledgment arrives, the caller retries once after 350 ms
  and waits another 350 ms before marking the peer unreachable. On a scheduled
  tick it then tries TCP. TCP success alone cannot mark the peer reachable.
  If neither UDP send was queued, the previous health hint remains.

Ordinary probes and scheduled checks rotate independently in sorted ID order,
starting after the local ID. This lets every peer receive a root check even
when the number of peers divides the check interval. If the scheduled peer
differs from the next ordinary peer, the ordinary peer keeps its turn.

The caller checks the reply's nonce, sender, endpoint and expected digest
length. If another operation replaces the peer during the round, the caller
discards that peer's remaining replies. A rejoin learned during the exchange
can still be followed by more batches. Overlapping ticks are skipped. Closing
the cluster stops both listeners and interrupts an outstanding tick.

`Cluster.members cluster` returns active members in stable ID order. Each
entry has `id`, `host`, `port` and `reachability`. Use the full set for placement.
Remote reachability starts at `Unknown` and follows local UDP outcomes
(`Reachable` or `Unreachable`). This hint may be a cycle old. It resets on
restart and never changes ownership.

## TCP synchronization

Each node maintains a compressed Merkle tree keyed by member ID. Leaves hash
the ID, canonical endpoint, revision and removal flag with SHA-256. Branches
hash the common ID prefix and ordered child summaries. Inserting a winning
change updates only its path to the root. The same records yield the same
root in any insertion order, including after a restart. Local reachability,
seed addresses and the UDP queue have no effect on the tree.

1. The initiator captures an immutable view and sends a `SyncHeader` with
   the cluster ID, sender, recipient, Merkle root and ordered summaries of
   its children. Empty trees and single records carry an empty first level.
   The initiator can also send complete levels below those children in
   `expansion.speculative`, in breadth-first order.
2. The responder checks every supplied branch against its parent, including
   branches under matching prefixes. Its header includes its own root and
   first level. Equal roots skip to the end markers.
3. Peers walk differing prefixes in ID order. Starting in the response
   header, each `SyncBranches` message bundles the required proofs for as
   many comparisons as the peer's verified summaries and frame space allow.
   Where the sender needs the peer's answer to continue, it can also expand
   complete levels below the last group of required branches. A matching
   subtree needs no reply.
4. Peers send missing records and newer versions in `SyncBatch` messages.
   A removal wins an equal revision. If live endpoints differ at the same
   revision, both peers send their version and apply the endpoint tie-break.
   Large missing subtrees are split into independently verifiable ranges.
5. Once the walk finishes, the initiator sends a zero-length frame. The
   responder returns a zero-length frame after processing the exchange.
   Concurrent changes outside the captured views remain eligible for the
   next exchange.

Each header or comparison frame has an **8 KiB speculative budget**.
It covers the encoded `BranchGroup` in `speculative`, including all branch
and summary fields. The first level and required proofs count only toward
the 64 KiB frame limit. Expansion stops before the next complete level
would exceed either limit. A narrow tree can fit several levels, while a
wide one can use just the required proofs. The receiver rejects oversized,
partial, out-of-order or invalid expansions before using them.

If a required group would overflow a frame, it goes into a separate frame.
Peers alternate when both owe proofs. After a record batch, the initiator
goes first if both sides need to send branches.

For example, changing just `member-09999` among `member-00000` through
`member-49999` takes seven frames in the test case. Two headers and two
comparison frames locate the change, followed by one record batch and two
end markers. Speculation trades extra summary bytes for fewer round trips.

Each frame starts with a four-byte big-endian payload length. Payloads are
limited to 64 KiB. The complete membership has no byte limit. The sender
pauses when the socket's write buffer fills. The receiver checks the ID
order, counts and hashes of all ranges in a batch before comparing the
records with the latest local membership. It atomically saves only the
winning changes, then publishes them and queues them for UDP gossip.

A disconnect, malformed frame or failed save leaves earlier batches committed.
The next exchange compares the current roots and skips records that already
match. No per-peer progress needs to be stored or restored.

Each listener admits up to 16 concurrent exchanges. Connections close after
10 seconds of inactivity or two minutes in total.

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

Startup builds the membership map, contact map and Merkle tree in one pass,
without buffering a separate array of records.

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
