module Cluster
  ( Cluster, Config, Node, Member, Reachability(..)
  , open, close, port, join, remove, members, gossip
  ) where

import Prelude

import Cluster.Gossip as Gossip
import Cluster.Membership (Membership)
import Cluster.Membership as Membership
import Cluster.Tcp as Tcp
import Cluster.Udp as Udp
import Cluster.Wire as Wire
import Control.Parallel (parOneOf)
import Data.Array as Array
import Data.Either (either, hush)
import Data.Foldable (all, for_, traverse_)
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..), fromMaybe, isJust)
import Data.Nullable (toMaybe)
import Data.Tuple (Tuple(..))
import Effect (Effect)
import Effect.AVar (AVar)
import Effect.AVar as Signal
import Effect.Aff (Aff, attempt, bracket, catchError, generalBracket, parallel, sequential, throwError)
import Effect.Aff.AVar as AVar
import Effect.Class (liftEffect)
import Effect.Exception (throw)
import Effect.Ref (Ref)
import Effect.Ref as Ref
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

type Node = Membership.Node

data Reachability = Unknown | Reachable | Unreachable

derive instance Eq Reachability

type Member = { id :: String, host :: String, port :: Int, reachability :: Reachability }

type Config =
  { clusterId :: String
  , nodeId :: String
  , host :: String
  , port :: Int
  , seeds :: Array Node
  , storage :: { load :: Effect (Maybe Uint8Array), save :: Uint8Array -> Effect Unit }
  }

type View = { table :: Membership, health :: Map String Reachability }

type Core =
  { config :: Config
  , view :: Ref View
  , queue :: Ref Gossip.Queue
  , closed :: AVar Unit
  }

newtype Cluster = Cluster
  { core :: Core
  , seeds :: Map String Node
  , tcp :: Tcp.Listener
  , udp :: Udp.Listener
  , port :: Int
  , rotation :: Ref { probe :: String, sync :: String, untilSync :: Int }
  , idle :: AVar Unit
  }

-- Leave room for the recipient and framing of the nested State in Exchange.
checkSize :: Uint8Array -> Effect Unit
checkSize bytes = when (Bytes.length bytes > Tcp.maxFrame - 128) $
  throw "Membership exceeds the full synchronization limit"

validate :: Config -> String -> Wire.State -> Maybe Membership
validate config expected state
  | state.clusterId == config.clusterId && state.nodeId == expected = Membership.fromChanges state.changes
  | otherwise = Nothing

snapshot :: Config -> Membership -> Wire.State
snapshot { clusterId, nodeId } table = { clusterId, nodeId, changes: Array.fromFoldable table }

-- Opening a node never enrolls it. Bind TCP first so port zero can select
-- the same ephemeral port for both sockets. Clean up on partial startup.
open :: Config -> Aff Cluster
open config = generalBracket start
  { killed: \_ -> liftEffect <<< close, failed: \_ -> liftEffect <<< close
  , completed: \_ _ -> pure unit
  } pure
  where
  start = do
    let seeds = Map.fromFoldable (map (\node -> Tuple node.id node) config.seeds)
        validSeed node = Membership.validId node.id && Membership.validEndpoint node
    core <- liftEffect do
      unless (Membership.validId config.clusterId && Membership.validId config.nodeId) $
        throw "Invalid cluster or node ID"
      unless (Membership.validHost config.host && between 0 65535 config.port) $
        throw "Invalid cluster bind address"
      unless (all validSeed config.seeds && Map.size seeds == Array.length config.seeds) $
        throw "Invalid or duplicate cluster seed"
      table <- config.storage.load >>= case _ of
        Nothing -> pure Map.empty
        Just bytes -> do
          checkSize bytes
          case toMaybe (Wire.stateCodec.decode bytes) >>= validate config config.nodeId of
            Just restored -> pure restored
            Nothing -> throw "Invalid membership snapshot or mismatched cluster or node ID"
      view <- Ref.new { table, health: Map.empty }
      queue <- Ref.new Gossip.empty
      closed <- Signal.empty
      pure { config, view, queue, closed }
    rotation <- liftEffect $ Ref.new { probe: "", sync: "", untilSync: 0 }
    idle <- AVar.new unit
    tcp <- Tcp.listen config.host config.port (acceptSync core)
    catchError (do
      number <- liftEffect $ Tcp.port tcp
      udp <- Udp.listen config.host number config.clusterId config.nodeId core.queue (merge core)
      pure (Cluster { core, seeds, tcp, udp, port: number, rotation, idle }))
      \err -> liftEffect (Tcp.close tcp) *> throwError err

port :: Cluster -> Int
port (Cluster c) = c.port

close :: Cluster -> Effect Unit
close (Cluster c) = do
  first <- Signal.tryPut unit c.core.closed
  when first (Udp.close c.udp *> Tcp.close c.tcp)

ensureOpen :: Core -> Effect Unit
ensureOpen core = do
  closed <- Signal.tryRead core.closed
  when (isJust closed) (throw "Cluster is closed")

-- Only committed changes enter the resend queue. Retransmissions and stale
-- snapshots neither reset the budget nor extend the lifetime of a change.
commit :: Core -> View -> Membership -> Effect Unit
commit core old table = when (table /= old.table) do
  bytes <- encode Wire.stateCodec (snapshot core.config table)
  checkSize bytes
  core.config.storage.save bytes
  let unchanged id _ = Map.lookup id table == Map.lookup id old.table
      changed = Map.filterWithKey (\id entry -> Map.lookup id old.table /= Just entry) table
  Ref.modify_ (Gossip.enqueue (Array.fromFoldable changed)) core.queue
  Ref.write { table, health: Map.filterWithKey unchanged old.health } core.view

merge :: Core -> Membership -> Effect Unit
merge core incoming = unless (Map.isEmpty incoming) do
  ensureOpen core
  view <- Ref.read core.view
  commit core view (Membership.merge view.table incoming)

change :: Cluster -> String -> Maybe Membership.Endpoint -> Effect Unit
change (Cluster c) id endpoint = do
  ensureOpen c.core
  view <- Ref.read c.core.view
  either throw (commit c.core view) (Membership.change id endpoint view.table)

join :: Cluster -> Node -> Effect Unit
join cluster node = change cluster node.id (Just { host: node.host, port: node.port })

remove :: Cluster -> String -> Effect Unit
remove cluster id = change cluster id Nothing

members :: Cluster -> Effect (Array Member)
members (Cluster c) = do
  view <- Ref.read c.core.view
  let status id
        | id == c.core.config.nodeId = Reachable
        | otherwise = fromMaybe Unknown (Map.lookup id view.health)
      member entry
        | entry.removed = Nothing
        | otherwise = Just { id: entry.id, host: entry.host, port: entry.port, reachability: status entry.id }
  pure (Array.mapMaybe member (Array.fromFoldable view.table))

acceptSync :: Core -> Uint8Array -> Effect (Maybe Uint8Array)
acceptSync core bytes = case toMaybe (Wire.exchangeCodec.decode bytes) of
  Just { recipient, state }
    | recipient == core.config.nodeId && state.nodeId /= recipient
    , Membership.validId state.nodeId
    , Just incoming <- validate core.config state.nodeId state -> do
        merge core incoming
        view <- Ref.read core.view
        Just <$> encode Wire.stateCodec (snapshot core.config view.table)
  _ -> pure Nothing

-- An explicit replacement invalidates replies still in flight. Both
-- transports can discover the same seed concurrently. Accept that case
-- only if the new entry is the one this peer also supplied.
stillCurrent :: Node -> View -> View -> Maybe Membership -> Boolean
stillCurrent peer before current incoming =
  let previous = Map.lookup peer.id before.table
      latest = Map.lookup peer.id current.table
  in previous == latest || case previous, latest of
    Nothing, Just entry -> entry.host == peer.host && entry.port == peer.port &&
      (incoming >>= Map.lookup peer.id) == latest
    _, _ -> false

-- TCP is independent of UDP success. A partition can drop all heartbeats
-- and still allow full repair on a later round.
sync :: Core -> Node -> Aff Unit
sync core peer = do
  view <- liftEffect (Ref.read core.view)
  request <- encode Wire.exchangeCodec { recipient: peer.id, state: snapshot core.config view.table }
  result <- attempt (Tcp.request peer.host peer.port request)
  let response = hush result >>= toMaybe <<< Wire.stateCodec.decode >>= validate core.config peer.id
  for_ response \incoming -> liftEffect do
    current <- Ref.read core.view
    when (stillCurrent peer view current response) (merge core incoming)

heartbeat :: Cluster -> Node -> Aff Unit
heartbeat (Cluster c) peer = do
  before <- liftEffect $ Ref.read c.core.view
  response <- Udp.probe c.udp peer
  liftEffect do
    current <- Ref.read c.core.view
    when (stillCurrent peer before current response) do
      for_ response (merge c.core)
      let outcome = if isJust response then Reachable else Unreachable
      Ref.modify_ (\view -> case Map.lookup peer.id view.table of
        Just entry | entry.host == peer.host && entry.port == peer.port ->
          view { health = Map.insert peer.id outcome view.health }
        _ -> view) c.core.view

-- Rotate the two cursors independently so periodic sync reaches every peer
-- even when the number of peers divides the sync interval.
roundTrip :: Cluster -> Aff Unit
roundTrip cluster@(Cluster c) = do
  view <- liftEffect (Ref.read c.core.view)
  rotation <- liftEffect (Ref.read c.rotation)
  let next cursor = Membership.nextPeer c.core.config.nodeId c.seeds cursor view.table
  for_ (next rotation.probe) \peer -> do
    let full = if rotation.untilSync == 0 then next rotation.sync else Nothing
    liftEffect $ Ref.write
      { probe: peer.id, sync: fromMaybe rotation.sync (_.id <$> full)
      , untilSync: if isJust full then 29 else rotation.untilSync - 1
      } c.rotation
    sequential $ parallel (heartbeat cluster peer) *> parallel (traverse_ (sync c.core) full)

-- The caller sets the tick frequency. Overlapping ticks are skipped.
gossip :: Cluster -> Aff Unit
gossip cluster@(Cluster c) = do
  liftEffect (ensureOpen c.core)
  let release = traverse_ (\_ -> liftEffect (void (Signal.tryPut unit c.idle)))
      run _ = do
        result <- parOneOf [ attempt (roundTrip cluster), AVar.read c.core.closed $> pure unit ]
        either throwError pure result
  bracket (AVar.tryTake c.idle) release (traverse_ run)
