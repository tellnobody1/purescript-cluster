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

**Upgrade all peers together.** Inline leaf records change the Protobuf
encoding of Merkle branches. TCP synchronization requires the new format
on both peers. The UDP heartbeat, membership storage contract and public
API are unchanged.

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

Each TCP frame starts with a four-byte big-endian length followed by a
`SyncFrame` payload of 1 to 65,536 bytes. The complete exchange has no byte
limit. The sender pauses when the socket's write buffer fills.

1. Each peer captures an immutable view. Its first frame includes a header
   with the cluster ID, sender, recipient, root and ordered child summaries.
   Empty trees and single records carry an empty first level. The initiator
   can include speculative branches. If the roots match, the responder
   finishes in its first frame and neither peer needs to save anything.
2. Peers walk differing prefixes in ID order. Starting with the response
   header, each frame can carry the proofs for several comparisons. A peer
   that needs more information can include additional complete levels below
   its last required group. A matching subtree needs no reply.
3. While waiting for the other peer's summaries, the sender can replace
   individual leaf summaries with complete records. It does so only when
   the encoded record is smaller and fits the speculative budget. This
   also applies to the initiator's first level. A single branch can mix
   records and summaries, for example when a long IPv6 endpoint would
   make one record larger than its summary.
4. The receiver hashes the inline records and merges them with the ordered
   summaries to verify each parent. Only records selected by the comparison
   enter a batch. Matching siblings and stale candidates are discarded.
   Missing subtrees split into verifiable ranges as needed. A removal wins
   an equal revision. For conflicting live endpoints at the same revision,
   peers compare both records to break the tie.
5. Peers send any remaining records with the header or proofs if the batch
   fits, or in a separate frame. They alternate when both owe work.
   The receiver checks record order, counts, hashes and the completion
   flag before applying changes. It combines verified inline and explicit
   records in ID order, compares them with the latest membership, atomically
   saves winning changes, then publishes them and queues them for UDP gossip.
6. Each reply confirms successful persistence of the changes resolved
   before that reply. The final proof can carry `finished = true` and
   acknowledge an inline update in the same frame. If the last sender still
   needs confirmation for any batch, the receiver returns a separate frame
   with `finished = true` and no header, branches or changes. A disconnect
   cannot substitute for an acknowledgment.

The **8 KiB speculative budget** is shared per frame. It covers the entire
encoded `expansion.speculative` group plus the encoded `leaves` fields in
the first level and required proofs. Inline records inside speculative
branches count once. The sender adds complete levels in breadth-first
order while they fit. Required summaries and explicit changes count only
toward the 64 KiB frame limit.

In the 50,000-member test, the initiator narrows the difference to
`member-09990` through `member-09999` and includes those ten records in
the third frame of the exchange. They occupy 340 bytes in place of 560 bytes
of leaf summaries. With a newer `member-09999` on the initiator, the
responder saves just that update and confirms it in frame four. If the
responder has the newer record, frame four includes it and frame five
acknowledges persistence.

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
