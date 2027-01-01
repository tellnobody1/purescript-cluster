module Test.Cluster (verify) where

import Prelude

import Cluster (Reachability(..))
import Cluster as Cluster
import Cluster.Membership as Membership
import Cluster.Wire as Wire
import Control.Promise (Promise, fromAff)
import Data.Either (isLeft)
import Data.Foldable (for_)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe)
import Effect (Effect)
import Effect.Class (liftEffect)
import Effect.Console (log)
import Effect.Exception (throw, try)
import Effect.Ref as Ref
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes
import Test.Cluster.Loopback as Loopback

check :: Boolean -> String -> Effect Unit
check ok message = unless ok (throw message)

reject :: forall a. Effect a -> String -> Effect Unit
reject action label = do
  result <- try action
  check (isLeft result) label

wire :: Uint8Array -> Effect Unit
wire bytes = do
  let a = { id: "a", url: "https://a.example/rpc", revision: 1.0, removed: false }
      b = { id: "b", url: "", revision: 4294967295.0, removed: true }
      state = { clusterId: "test", nodeId: "a", changes: [ a, b ] }
      exchange = { recipient: "b", state }
      codec = Wire.gossip.input
  check (toMaybe (codec.decode bytes) == Just exchange) "Could not read protoc exchange"
  encoded <- encode codec exchange
  check (encoded == bytes) "Gossip bytes differ from protoc"
  -- Version zero, missing addresses, and duplicates cannot enter a live view.
  for_ [ [ a, a ], [ a { revision = 0.0 } ], [ a { url = "" } ], [ b { url = a.url } ] ] \bad ->
    check (Membership.fromChanges bad == Nothing) "Invalid membership accepted"
  check (isLeft (Membership.change b.id (Just a.url) (Map.singleton b.id b))) "Revision wrapped"

convergence :: Effect Unit
convergence = do
  let a = { id: "a", url: "http://a", revision: 1.0, removed: false }
      old = Map.singleton a.id a
      moved = Map.singleton a.id (a { revision = 2.0, url = "http://other" })
      deleted = Map.singleton a.id (a { revision = 2.0, url = "", removed = true })
      rejoined = Map.singleton a.id (a { revision = 3.0 })
      other = Map.singleton "b" (a { id = "b", url = "http://b" })
      views = [ Map.empty, old, Map.union old other, moved, deleted, rejoined, other
              , Map.singleton a.id (a { revision = 2.0, url = "http://third" }) ]
      merge = Membership.merge
  check (merge deleted moved == deleted) "A concurrent endpoint change defeated removal"
  check (merge old deleted == deleted && merge deleted rejoined == rejoined) "Stale state won"
  for_ views \x -> do
    check (merge x x == x) "Repeated gossip changed membership"
    for_ views \y -> do
      check (merge x y == merge y x) "Membership depends on arrival order"
      for_ views \z ->
        check (merge (merge x y) z == merge x (merge y z)) "Membership depends on delivery order"

persistence :: Effect Unit
persistence = do
  saved <- Ref.new Nothing
  writes <- Ref.new 0
  let storage = { load: Ref.read saved, save: \bytes -> do
                    Ref.write (Just bytes) saved
                    Ref.modify_ (_ + 1) writes
                }
      a = { id: "a", url: "http://a:8000" }
      b = { id: "b", url: "https://[::1]:3000/peer" }
      config = { clusterId: "test", nodeId: "a", seeds: [ b ], storage }
  cluster <- Cluster.open config
  for_ [ "", "ftp://host", "http://", "https://a/", "http://a?b", "http://a:99999" ] \url ->
    reject (Cluster.join cluster { id: "x", url }) "Accepted an invalid endpoint"
  reject (Cluster.remove cluster "") "Removed an empty ID"
  reject (Cluster.open (config { seeds = [ b, b ] })) "Duplicate seed IDs"
  Cluster.join cluster b
  Cluster.join cluster a
  Cluster.join cluster a
  Cluster.remove cluster a.id
  Cluster.remove cluster a.id
  count <- Ref.read writes
  check (count == 3) "Repeated admin operations rewrote the snapshot"
  restored <- Cluster.open config
  active <- Cluster.members restored
  check (active == [ { id: b.id, url: b.url, reachability: Unknown } ]) "Incorrect restored membership"
  Cluster.join restored a
  bytes <- Ref.read saved
  let revision = do
        raw <- bytes
        state <- toMaybe (Wire.stateCodec.decode raw)
        table <- Membership.fromChanges state.changes
        _.revision <$> Map.lookup a.id table
  check (revision == Just 3.0) "Restart lost the removal or re-added self"
  reject (Cluster.open (config { nodeId = "b" })) "Restored another node's state"
  reject (Cluster.open (config { clusterId = "other" })) "Restored a foreign cluster"
  let failed = storage { save = \_ -> throw "disk full" }
  blocked <- Cluster.open (config { storage = failed })
  before <- Cluster.members blocked
  reject (Cluster.remove blocked b.id) "Failed write reported success"
  after <- Cluster.members blocked
  check (before == after) "Published a change after failed persistence"
  Ref.write (Just (Bytes.fromArray [ 255 ])) saved
  reject (Cluster.open config) "Corrupt snapshot treated as an empty cluster"

verify :: Uint8Array -> Effect (Promise Unit)
verify bytes = fromAff do
  liftEffect do
    wire bytes
    convergence
    persistence
  Loopback.verify
  liftEffect $ log "Cluster passed Protobuf, convergence, restart and loopback checks"
