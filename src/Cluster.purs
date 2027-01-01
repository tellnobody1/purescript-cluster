module Cluster
  ( Cluster, Config, Node, Member, Reachability(..)
  , open, join, remove, members
  , path, handle, gossip
  ) where

import Prelude

import Cluster.Membership (Membership)
import Cluster.Membership as Membership
import Cluster.Wire as Wire
import Connect (failure)
import Connect.Client (call, defaultOptions)
import Connect.Http (Request, Response)
import Connect.Server (unary)
import Data.Array as Array
import Data.Either (Either(..), either, hush)
import Data.Foldable (all, for_, traverse_)
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..), fromMaybe)
import Data.Nullable (toMaybe)
import Data.Tuple (Tuple(..))
import Effect (Effect)
import Effect.AVar (AVar)
import Effect.AVar as AVar
import Effect.Aff (Aff, attempt, bracket)
import Effect.Class (liftEffect)
import Effect.Exception (throw)
import Effect.Ref (Ref)
import Effect.Ref as Ref
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)

type Node = Membership.Node

data Reachability = Unknown | Reachable | Unreachable

derive instance Eq Reachability

type Member = { id :: String, url :: String, reachability :: Reachability }

type Config =
  { clusterId :: String
  , nodeId :: String
  , seeds :: Array Node
  , storage :: { load :: Effect (Maybe Uint8Array), save :: Uint8Array -> Effect Unit }
  }

type View = { table :: Membership, health :: Map String Reachability }

newtype Cluster = Cluster
  { config :: Config
  , seeds :: Map String Node
  , view :: Ref View
  , cursor :: Ref String
  , idle :: AVar Unit
  }

-- Opening a node never enrolls it. Only an explicit join can undo a removal.
open :: Config -> Effect Cluster
open config = do
  let seeds = Map.fromFoldable (map (\node -> Tuple node.id node) config.seeds)
      validSeed node = Membership.validId node.id && Membership.validUrl node.url
  unless (Membership.validId config.clusterId && Membership.validId config.nodeId) $
    throw "Invalid cluster or node ID"
  unless (all validSeed config.seeds && Map.size seeds == Array.length config.seeds) $
    throw "Invalid or duplicate cluster seed"
  table <- config.storage.load >>= case _ of
    Nothing -> pure Map.empty
    Just bytes -> case toMaybe (Wire.stateCodec.decode bytes) >>= validate config config.nodeId of
      Just restored -> pure restored
      Nothing -> throw "Invalid membership snapshot or mismatched cluster or node ID"
  view <- Ref.new { table, health: Map.empty }
  cursor <- Ref.new ""
  idle <- AVar.new unit
  pure (Cluster { config, seeds, view, cursor, idle })

validate :: Config -> String -> Wire.State -> Maybe Membership
validate config expected state
  | state.clusterId == config.clusterId && state.nodeId == expected = Membership.fromChanges state.changes
  | otherwise = Nothing

snapshot :: Config -> Membership -> Wire.State
snapshot { clusterId, nodeId } table = { clusterId, nodeId, changes: Array.fromFoldable table }

-- A synchronous, atomic save keeps the durable view ahead of any response.
-- Never carry a failed probe across a replacement, even at the same URL.
commit :: Cluster -> Membership -> Effect Unit
commit (Cluster c) table = do
  old <- Ref.read c.view
  when (table /= old.table) do
    bytes <- encode Wire.stateCodec (snapshot c.config table)
    c.config.storage.save bytes
    let unchanged id _ = Map.lookup id table == Map.lookup id old.table
    Ref.write { table, health: Map.filterWithKey unchanged old.health } c.view

change :: Cluster -> String -> Maybe String -> Effect Unit
change cluster@(Cluster c) id endpoint = do
  view <- Ref.read c.view
  either throw (commit cluster) (Membership.change id endpoint view.table)

join :: Cluster -> Node -> Effect Unit
join cluster node = change cluster node.id (Just node.url)

remove :: Cluster -> String -> Effect Unit
remove cluster id = change cluster id Nothing

members :: Cluster -> Effect (Array Member)
members (Cluster c) = do
  view <- Ref.read c.view
  let status id
        | id == c.config.nodeId = Reachable
        | otherwise = fromMaybe Unknown (Map.lookup id view.health)
      member entry
        | entry.removed = Nothing
        | otherwise = Just { id: entry.id, url: entry.url, reachability: status entry.id }
  pure (Array.mapMaybe member (Array.fromFoldable view.table))

-- Mount handle at POST path on the host's private, peer-authenticated listener.
path :: String
path = Wire.gossip.path

handle :: Cluster -> Request -> Aff Response
handle cluster@(Cluster c) = unary Wire.gossip invalid (pure (Right unit)) \_ request -> do
  let sender = request.state.nodeId
      recipient = c.config.nodeId
  case validate c.config sender request.state of
    Just incoming | request.recipient == recipient && sender /= recipient && Membership.validId sender ->
      liftEffect do
        current <- Ref.read c.view
        let table = Membership.merge current.table incoming
        commit cluster table
        pure (Right (snapshot c.config table))
    _ -> pure (Left (failure 400 "invalid_argument" "Invalid membership exchange"))
  where
  invalid _ = failure 400 "invalid_argument"

-- Each call attempts one push/pull. Skip overlapping ticks and release
-- the slot on cancellation. Incoming gossip and admin operations never wait.
gossip :: Cluster -> Aff Unit
gossip cluster@(Cluster c) =
  bracket (liftEffect (AVar.tryTake c.idle)) release (traverse_ \_ -> roundTrip cluster)
  where
  release = traverse_ (\_ -> liftEffect (void (AVar.tryPut unit c.idle)))

roundTrip :: Cluster -> Aff Unit
roundTrip cluster@(Cluster c) = do
  before <- liftEffect (Ref.read c.view)
  cursor <- liftEffect (Ref.read c.cursor)
  for_ (Membership.nextPeer c.config.nodeId c.seeds cursor before.table) \peer -> do
    liftEffect (Ref.write peer.id c.cursor)
    let options = defaultOptions { baseUrl = peer.url, timeout = 1000 }
        request = { recipient: peer.id, state: snapshot c.config before.table }
    result <- attempt (call options Wire.gossip request)
    liftEffect do
      current <- Ref.read c.view
      -- Merge with the latest state, never the one sent on the wire.
      when (Map.lookup peer.id before.table == Map.lookup peer.id current.table) do
        outcome <- case hush result >>= hush >>= validate c.config peer.id of
          Nothing -> pure Unreachable
          Just incoming -> do
            commit cluster (Membership.merge current.table incoming)
            pure Reachable
        Ref.modify_ (\view -> case Map.lookup peer.id view.table of
          Just entry | entry.url == peer.url -> view { health = Map.insert peer.id outcome view.health }
          _ -> view) c.view
