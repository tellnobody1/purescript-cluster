module Test.Cluster (verify) where

import Prelude

import Cluster (Reachability(..))
import Cluster as Cluster
import Cluster.Membership as Membership
import Cluster.Wire as Wire
import Control.Promise (Promise, fromAff)
import Data.Either (Either(..), isLeft)
import Data.Foldable (for_)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe)
import Effect (Effect)
import Effect.Aff (Aff, attempt, bracket)
import Effect.Class (liftEffect)
import Effect.Console (log)
import Effect.Exception (throw, try)
import Effect.Ref as Ref
import Proto.Message (Message, encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes
import Test.Cluster.Gossip as Gossip
import Test.Cluster.Loopback as Loopback
import Test.Cluster.Tcp as Tcp

check :: Boolean -> String -> Effect Unit
check ok message = unless ok (throw message)

reject :: forall a. Effect a -> String -> Effect Unit
reject action label = do
  result <- try action
  check (isLeft result) label

fixture :: forall a. Eq a => Message a -> a -> Uint8Array -> Effect Unit
fixture codec value bytes = do
  check (toMaybe (codec.decode bytes) == Just value) "Could not read protoc fixture"
  encoded <- encode codec value
  check (encoded == bytes) "Encoded bytes differ from protoc"

wire :: Uint8Array -> Uint8Array -> Effect Unit
wire exchange heartbeat = do
  let a = { id: "a", host: "127.0.0.1", port: 7946, revision: 1.0, removed: false }
      b = { id: "b", host: "", port: 0, revision: 4294967295.0, removed: true }
      state = { clusterId: "test", nodeId: "a", changes: [ a, b ] }
  encoded <- encode Wire.stateCodec state
  fixture Wire.exchangeCodec { recipient: "b", state: encoded } exchange
  fixture Wire.heartbeatCodec
    { clusterId: "test", sender: "a", recipient: "b", nonce: "00000000-0000-4000-8000-000000000001"
    , ack: false, changes: [ b ]
    } heartbeat
  for_ [ [ a, a ], [ a { revision = 0.0 } ], [ a { host = "" } ], [ a { port = 0 } ]
       , [ b { host = a.host } ], [ b { port = 1 } ] ] \bad ->
    check (Membership.fromChanges bad == Nothing) "Invalid membership accepted"
  let endpoint = { host: a.host, port: a.port }
  check (isLeft (Membership.change b.id (Just endpoint) (Map.singleton b.id b))) "Revision wrapped"
  let expanded = endpoint { host = "0:0:0:0:0:0:0:1" }
      local = a { host = "::1" }
      table = Map.singleton a.id local
      joinExpanded = Membership.change a.id (Just expanded)
  check (joinExpanded Map.empty == Right { table, changes: [ local ] }) "Joined a noncanonical address"
  check (joinExpanded table == Right { table, changes: [] }) "Equivalent IPv6 join advanced the revision"
  check (Membership.fromChanges [ a { host = expanded.host } ] == Just table)
    "Gossip retained a noncanonical address"

convergence :: Effect Unit
convergence = do
  let a = { id: "a", host: "127.0.0.1", port: 7946, revision: 1.0, removed: false }
      old = Map.singleton a.id a
      moved = Map.singleton a.id (a { revision = 2.0, port = 8000 })
      deleted = Map.singleton a.id (a { revision = 2.0, host = "", port = 0, removed = true })
      rejoined = Map.singleton a.id (a { revision = 3.0 })
      b = a { id = "b", port = 8001 }
      other = Map.singleton b.id b
      views = [ Map.empty, old, Map.union old other, moved, deleted, rejoined, other
              , Map.singleton a.id (a { revision = 2.0, port = 8002 })
              , Map.singleton a.id (a { revision = 2.0, host = "127.0.0.2" }) ]
      merge x y = (Membership.merge x y).table
  check (merge deleted moved == deleted) "A concurrent endpoint change defeated removal"
  check (merge old deleted == deleted && merge deleted rejoined == rejoined) "Stale state won"
  check ((Membership.merge deleted (Map.union moved other)).changes == [ b ])
    "A losing change entered the retransmission queue"
  for_ views \x -> do
    check (Membership.merge x x == { table: x, changes: [] }) "Repeated gossip produced changes"
    for_ views \y -> do
      check (merge x y == merge y x) "Membership depends on arrival order"
      for_ views \z ->
        check (merge (merge x y) z == merge x (merge y z)) "Membership depends on delivery order"

persistence :: Aff Unit
persistence = do
  saved <- liftEffect $ Ref.new Nothing
  writes <- liftEffect $ Ref.new 0
  let save bytes = Ref.write (Just bytes) saved *> Ref.modify_ (_ + 1) writes
      storage = { load: Ref.read saved, save }
      a = { id: "a", host: "127.0.0.1", port: 8000 }
      b = { id: "b", host: "127.0.0.1", port: 8001 }
      config = { clusterId: "test", nodeId: "a", host: a.host, port: 0, seeds: [ b ], storage }
      withNode opts use = bracket (Cluster.open opts) (liftEffect <<< Cluster.close) (liftEffect <<< use)
      rejectOpen opts label = do
        result <- attempt (withNode opts (const (pure unit)))
        liftEffect $ check (isLeft result) label
      rejectSnapshot bytes = rejectOpen (config { storage = storage { load = pure (Just bytes) } })
  rejectOpen (config { seeds = [ b, b ] }) "Duplicate seed IDs"
  withNode config \cluster -> do
    for_ [ "", "localhost", "0.0.0.0", "::", "0:0:0:0:0:0:0:0", "https://a/" ] \host ->
      reject (Cluster.join cluster (a { host = host })) "Accepted an invalid peer host"
    for_ [ -1, 0, 65536 ] \port ->
      reject (Cluster.join cluster (a { port = port })) "Accepted an invalid peer port"
    check (Membership.sameHost "::1" "0:0:0:0:0:0:0:1") "Equivalent IPv6 addresses differ"
    reject (Cluster.remove cluster "") "Removed an empty ID"
    Cluster.join cluster b
    Cluster.join cluster a
    Cluster.join cluster a
    Cluster.remove cluster a.id
    Cluster.remove cluster a.id
    count <- Ref.read writes
    check (count == 3) "Repeated admin operations rewrote the snapshot"
  withNode config \restored -> do
    active <- Cluster.members restored
    check (active == [ { id: b.id, host: b.host, port: b.port, reachability: Unknown } ])
      "Incorrect restored membership"
    Cluster.join restored a
    bytes <- Ref.read saved
    let revision = do
          raw <- bytes >>= Wire.restore
          state <- toMaybe (Wire.stateCodec.decode raw)
          table <- Membership.fromChanges state.changes
          _.revision <$> Map.lookup a.id table
    check (revision == Just 3.0) "Restart lost the removal or re-added self"
  rejectOpen (config { nodeId = "b" }) "Restored another node's state"
  rejectOpen (config { clusterId = "other" }) "Restored a foreign cluster"
  let failed = storage { save = \_ -> throw "disk full" }
  withNode (config { storage = failed }) \blocked -> do
    before <- Cluster.members blocked
    reject (Cluster.remove blocked b.id) "Failed write reported success"
    after <- Cluster.members blocked
    check (before == after) "Published a change after failed persistence"
  let active = { id: a.id, host: a.host, port: a.port, revision: 1.0, removed: false }
      removed = { id: b.id, host: "", port: 0, revision: 2.0, removed: true }
      state changes = { clusterId: config.clusterId, nodeId: config.nodeId, changes }
  prefix <- encode Wire.stateCodec (state [ active ])
  raw <- encode Wire.stateCodec (state [ active, removed ])
  altered <- encode Wire.stateCodec (state [ active, removed { id = "c" } ])
  wrapped <- liftEffect (Wire.snapshot raw)
  -- This small fixture has a one-byte field tag and a one-byte length.
  -- Alter one ID byte, leaving a valid State with a stale CRC.
  let boundary = 2 + Bytes.length prefix
      damaged = Bytes.concatAll
        [ Bytes.slice wrapped 0 2, altered
        , Bytes.slice wrapped (2 + Bytes.length raw) (Bytes.length wrapped)
        ]
  rejectSnapshot raw "Accepted unwrapped State as a snapshot"
  rejectSnapshot (Bytes.slice wrapped 0 boundary) "Truncation silently dropped a removal"
  rejectSnapshot damaged "Accepted snapshot with a corrupt member ID"
  rejectSnapshot (Bytes.fromArray [ 255 ]) "Corrupt snapshot treated as an empty cluster"

verify :: Uint8Array -> Uint8Array -> Effect (Promise Unit)
verify exchange heartbeat = fromAff do
  liftEffect do
    wire exchange heartbeat
    convergence
    Gossip.verify
  persistence
  Tcp.verify
  Loopback.verify
  liftEffect $ log "Cluster passed Protobuf, convergence, persistence, UDP gossip and TCP synchronization checks"
