# purescript-cluster

Dynamo-style membership for a small cluster of storage nodes running PureScript on Bun.
Each node maintains its own membership table and periodically exchanges it with one peer.
A timeout only affects the local reachability hint. Only explicit membership changes can
add a node, update its address or remove it.

The host owns its private HTTP listener, gossip timer and durable storage. The library
has no database dependency. Partition placement, request routing, replication and data
migration belong to the storage service.

## Use from Spago

Add `dynamo-cluster` to your package dependencies. Copy the pinned `connectrpc` and
`protobuf` entries from [spago.yaml](spago.yaml) into your workspace's
`extraPackages` and add the following entry there. Replace the placeholder with the
commit you want to use. Consumers need no Protobuf generation step.

```yaml
dynamo-cluster:
  git: https://github.com/tellnobody1/purescript-cluster.git
  ref: <commit SHA>
```

## Run a node

Use the `Cluster` module. This example keeps the snapshot in memory for a local test.
Use durable storage for a real node.

```purescript
module Example where

import Prelude
import Cluster as Cluster
import Control.Monad.Rec.Class (forever)
import Data.Maybe (Maybe(..))
import Effect (Effect)
import Effect.Aff (Aff, Milliseconds(..), delay)
import Effect.Ref as Ref

start :: Effect Cluster.Cluster
start = do
  saved <- Ref.new Nothing
  Cluster.open
    { clusterId: "local"
    , nodeId: "b"
    , seeds: [ { id: "a", url: "http://127.0.0.1:9001" } ]
    , storage:
        { load: Ref.read saved
        , save: \bytes -> Ref.write (Just bytes) saved
        }
    }

admit :: Cluster.Cluster -> Effect Unit
admit cluster = Cluster.join cluster { id: "b", url: "http://127.0.0.1:9002" }

run :: Cluster.Cluster -> Aff Unit
run cluster = forever do
  Cluster.gossip cluster
  delay (Milliseconds 1000.0)
```

1. Start each node with a unique stable ID and the same cluster ID. Seeds are contact
   addresses. Opening a node enrolls neither the node nor its seeds.
2. Mount `Cluster.handle cluster` at `POST` on `Cluster.path` under each advertised
   base URL. The handler takes a Fetch request and returns an `Aff Response`.
   Only allow trusted peers to reach this route. Enforce authentication and request
   size limits at the listener or proxy. Cluster and recipient IDs check routing only.
3. Run the loop in a supervised fiber and cancel it at shutdown. Each call exchanges
   the full table with one peer in ID order with a one-second deadline. Overlapping
   calls skip the round. The loop retries unreachable peers on subsequent cycles.
4. Use `Cluster.join` once per node, including the first, on any one cluster instance.
   For example, run `admit` on node A to add B. Repeating it on every restart could
   undo an explicit removal. To retire B, call `Cluster.remove cluster "b"` after the
   host has arranged data migration.

IDs contain ASCII letters, digits, dots, underscores and hyphens. Use HTTP or HTTPS
base URLs without credentials, a trailing slash, query or fragment. A path prefix is
allowed. Active membership takes precedence over seed addresses. A configured seed
remains a gossip route after removal so separated peers can reconcile. Remove obsolete
seeds from configuration when decommissioning them.

## Read membership

`Cluster.members cluster` returns the active members in stable ID order. Each entry
has `id`, `url` and `reachability`. Use the full set for placement. Use reachability
only to choose whom to contact first. It reflects the last outbound exchange and
can be a full cycle old. Remote members start as `Unknown` and transition to
`Reachable` or `Unreachable`. This information stays local and resets on restart.

## Persistence and conflicts

Give each node its own atomic snapshot store. `load` returns `Nothing` on first use
and `Just bytes` on restart. `save` must synchronously replace the snapshot or throw
before publishing a change. Never reenter the cluster from a storage callback.
A failed save leaves the previous view intact. Corrupt or mismatched snapshots
fail startup. The [wire schema](cluster.proto) defines both the stored state and the
ConnectRPC exchange.

Each explicit change increments a per-node revision. Gossip retains the highest
revision, with removal winning ties and the lexicographically greater URL breaking
ties between concurrent joins. Removed IDs keep a tombstone indefinitely so stale
peers cannot undo an observed removal. Rejoin through a peer that has seen the
removal. Sequence administrative changes to the same ID and wait for convergence
before relying on their order. There is no consensus or atomic cluster-wide cutover.

## Develop

Use Bun 1.5 and protoc 37 or newer. `make build` installs the pinned tools and
compiles the library. `make test` runs normal and optimized PureScript builds,
checks the codecs against protoc, and starts temporary loopback servers for
membership, failure and recovery tests. See [the loopback test](test/Loopback.purs)
for a complete Bun listener.
