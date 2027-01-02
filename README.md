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
   If direct TCP repair fails, the node tries a different configured seed
   address for the same ID, provided the peer is still current. Local storage
   errors propagate to the caller of `gossip` and skip this retry.
3. Explicitly join each member once, including the first node. For example,
   call `admitB` on A. A later join can change an endpoint or undo a removal,
   so keep membership administration separate from process startup.
4. Call `Cluster.remove cluster "b"` after arranging data migration. A seed
   remains a gossip contact after removal so separated peers can reconcile.
   Remove obsolete seeds from configuration when decommissioning them.

## What happens on a tick

Each active tick probes one peer over UDP. A probe and its acknowledgment
carry up to 1,200 bytes each, including any recent changes. The queue retains
at most 256 distinct changes. A newer change replaces its predecessor. Each
change rotates through up to three sends.

The first tick with a peer requests a Merkle root. Until a check succeeds,
the node retries after one to four active ticks, chosen at random. After a
matching root or a successful TCP exchange, checks run every 30 active ticks.

- An **ordinary tick** carries only the probe, acknowledgment and gossip.
- On a **scheduled tick**, each side sends its 32-byte SHA-256 Merkle root
  and the sum of its membership revisions. Only the request includes a
  32-byte membership fingerprint. The responder applies the probe's changes
  before replying. The caller applies the reply's changes before comparing
  roots. Matching roots complete the check without further repair.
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

### Which peer opens TCP?

When roots differ, the peer with the larger revision sum usually opens TCP.
For a single revision increase, this puts the newer record in the opening
frame when XOR reconciliation succeeds. The other peer can save the record
and acknowledge it in frame two, whichever peer scheduled the check.

Each node adds revisions during startup and updates the sum by the difference
between the new and previous revisions on each replacement. Tombstones count.
Two unsigned 32-bit words keep the sum exact above 2⁵³. The sum only predicts
direction. Equal sums can hide conflicting records, and both peers can have
updates. Only matching full roots let peers skip repair.

The fingerprint helps the responder decide whether its UDP reply can close
the gap. Each byte represents one of 32 buckets. To select a bucket, take
the low five bits of the first SHA-256 byte of the length-prefixed member
ID, encoded as a Protobuf string without a field tag. XOR the first byte
of each member's Merkle leaf digest into its bucket. Replacing a record
XORs out the old contribution and XORs in the new one in the same bucket.
This includes removals and changes that keep the same revision.

The responder selects the changes that fit in its 1,200-byte reply. It
ignores the buckets of those IDs when comparing fingerprints. A difference
in any other bucket must survive the reply. If the responder is ahead in
revision sum and the roots differ, this remaining difference lets it set
`reverse = true` and open TCP using the check nonce. Records left in the
queue for a later datagram do not mask a bucket.

If all remaining bytes match, the responder leaves the decision to the
caller. When gossip resolves everything, neither peer opens TCP. Two IDs
can share a bucket and different records can produce the same fingerprint.
If the full roots still differ, the caller opens TCP directly. Without
packet loss, either direction uses two UDP datagrams.

The caller's ID, source address and port must match a current membership
or seed contact. If the check itself adds or replaces the caller's record,
the responder leaves the connection to the caller. Each node allows one
active callback per peer and 16 in total. A repeated check with the same
nonce can reuse an active callback.

The caller registers the nonce before sending the check and can hold one
matching TCP opening if it arrives first. It saves winning changes from
the UDP reply before comparing the full SHA-256 roots and revision sums
again.

- If a concurrent update closes the gap, the caller discards any pending
  opening without acknowledging it.
- If the responder is still ahead and confirmed the reverse connection,
  the caller processes the opening against the updated membership. When
  XOR reconciliation recovers the remaining change, the caller verifies
  it, saves it and acknowledges persistence in frame two.
- If the roots differ and the caller has caught up or overtaken the
  responder in revision sum, the caller discards the opening and dials
  directly.

If repair is still needed and the responder declines, the caller opens
TCP directly. This can happen during bootstrap when the responder has
no contact for the caller. A newer record on the responder can then take
three TCP frames, including the final acknowledgment. The caller also
dials directly if the reverse opening fails to arrive within 350 ms of
the reply or the reverse exchange fails in transit.
Once a valid opening arrives, the usual TCP deadlines apply. A local save
failure aborts the tick without a retry.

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
   Both headers echo the scheduled check nonce on a reverse connection and
   carry an empty nonce on a direct connection.
   Empty trees and single records carry an empty first level. The initiator
   can include speculative branches, XOR buckets and compact Merkle hints.
   Equal roots finish the exchange immediately without a save. For unequal
   roots the responder first tries to recover a single change from the
   buckets and verify it against the full root.
2. If recovery is unavailable or fails verification, peers walk differing
   prefixes in ID order on the same connection. Starting with the response
   header, each frame can carry the proofs for several comparisons. A peer
   that needs more information can include additional complete levels below
   its last required group. In the opening reply, the responder can use
   the hints to focus those extra levels on a single child. A matching
   subtree needs no reply.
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

The **8 KiB speculative budget** is shared per frame. It covers the encoded
`expansion.speculative` group, the encoded `leaves` fields in the first level
and required proofs, and each nonempty `buckets`, nonempty `hints` or
nonzero `target` field including its tag and any length prefix. Inline
records inside speculative branches count once. Required summaries and
explicit changes count only toward the 64 KiB frame limit.

### XOR reconciliation

Each node maintains eight buckets indexed by `revision % 8`. A record
contributes one length byte, the canonical Protobuf `Change` encoding and
zero padding to 160 bytes. On replacement, the node XORs out the old record
and XORs in the new one. Removals participate like any other record. Startup
rebuilds the buckets during the existing storage scan. They require no
additional storage or per-peer state.

The opening frame includes all eight buckets when some branches remain
unexpanded and 1,283 bytes fit after the speculative proofs. The responder
XORs corresponding buckets. Identical records cancel. A missing member can
leave one record, and a replacement in different buckets can leave two
versions of the same ID.

The responder checks the encoding, padding, bucket and local version. It
reconstructs the initiator's tree by updating just the affected path in
its immutable view. For a member missing on the initiator, it computes the
root with that ID excluded, leaving stored records untouched. **The complete
SHA-256 root and metadata must match** before either side can use a recovered
record. Multiple differences, same-bucket replacements and invalid candidates
fall back to Merkle comparisons.

In the [50,000-member test](test/Pipeline.purs), a revision change from 1
to 2 uses 5,051 speculative bytes in the opening frame, including the hints.
The responder sends a final header with `reconciled = true` and the winning
root. The table shows both possible TCP roles. Scheduled UDP checks aim to
put the newer record on the initiator. A fallback or a concurrent update
can still put it on the responder.

| Newer record | TCP exchange |
| --- | --- |
| Initiator | The responder saves the recovered record before sending the matching root in frame two. |
| Responder | Frame two carries the record. The initiator reproduces the winning root, saves the record and acknowledges in frame three. |

A failed save suppresses the acknowledgment. If the roots already match
or recovery falls back, the bucket field adds 1,283 bytes to an opening
that includes it. When roots already match at the responder, it opens no
TCP connection.

### Compact Merkle hints

The initiator adds complete levels in breadth-first order while they fit.
If the next level has branches to choose between and the remaining budget
after the buckets covers all hints, the initiator sends one child count
byte per unexpanded internal parent followed by the first two bytes of
each child's SHA-256 digest in order.
The receiver already knows the parent prefixes from the verified levels.

For a single aligned parent with one differing internal child, the responder
can spend its budget expanding just that child and its descendants. The
`target` field identifies the child by its one-based position among the
internal children. Zero selects the whole level. Missing, matching or
ambiguous hints fall back to the ordinary comparison.

**Only full SHA-256 digests establish equality.** Both peers compare all
siblings in the required proofs. A stale hint or a shared two-byte prefix
can cost another comparison. It cannot skip a difference, validate a record
or acknowledge a save.

In the same test, revisions 1 and 9 share a bucket. The fallback uses 500
hints across 50 parents occupying 1,050 bytes before Protobuf framing.
The responder expands `member-099` and includes 100 candidate records in
frame two. When its `member-09999` is newer, the initiator saves just
that record and acknowledges it with the
remaining proofs in frame three. When the initiator has the newer record,
it sends the update in frame three and the responder confirms persistence
in frame four.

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

Startup builds the membership map, contact map, Merkle tree, revision sum,
UDP fingerprint and TCP XOR buckets in one pass without buffering a
separate array of records.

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
[the loopback tests](test/Loopback.purs) for recovery and shutdown examples
and [the direction tests](test/Direction.purs) for reordered replies and
reverse connection failures.
