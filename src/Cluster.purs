module Cluster
  ( Cluster, Config, Storage, Change, Node, Member, Reachability(..)
  , open, close, port, join, remove, members, gossip
  ) where

import Prelude

import Cluster.Gossip as Gossip
import Cluster.Membership (Membership)
import Cluster.Membership as Membership
import Cluster.Sync as Sync
import Cluster.Tcp as Tcp
import Cluster.Udp as Udp
import Cluster.Wire as Wire
import Control.Parallel (parOneOf)
import Data.Array as Array
import Data.Either (either, isRight)
import Data.Foldable (all, foldl, for_, traverse_)
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..), fromMaybe, isJust, maybe)
import Data.Traversable (traverse)
import Data.Tuple (Tuple(..))
import Effect (Effect)
import Effect.AVar (AVar)
import Effect.AVar as Signal
import Effect.Aff (Aff, attempt, bracket, catchError, generalBracket, parallel, sequential, throwError)
import Effect.Aff.AVar as AVar
import Effect.Class (liftEffect)
import Effect.Exception (catchException, throw, throwException)
import Effect.Random (randomInt)
import Effect.Ref (Ref)
import Effect.Ref as Ref

type Node = Membership.Node

type Change = Membership.Change

-- Bind the store to one cluster and local node. Emit one row per ID
-- synchronously, including tombstones. Save each batch atomically.
type Storage =
  { load :: (Change -> Effect Unit) -> Effect Unit
  , save :: Array Change -> Effect Unit
  }

data Reachability = Unknown | Reachable | Unreachable

derive instance Eq Reachability

type Member = { id :: String, host :: String, port :: Int, reachability :: Reachability }

type Config =
  { clusterId :: String
  , nodeId :: String
  , host :: String
  , port :: Int
  , seeds :: Array Node
  , storage :: Storage
  }

type View =
  { snapshot :: Sync.Snapshot
  , contacts :: Map String Node
  , health :: Map String Reachability
  }

type Core =
  { config :: Config
  , seeds :: Map String Node
  , view :: Ref View
  , session :: Sync.Session
  , queue :: Ref Gossip.Queue
  , closed :: AVar Unit
  }

type Rotation = { probe :: String, sync :: String, untilSync :: Int, bootstrap :: Boolean }

newtype Cluster = Cluster
  { core :: Core
  , tcp :: Tcp.Listener
  , udp :: Udp.Listener
  , port :: Int
  , rotation :: Ref Rotation
  , idle :: AVar Unit
  }

loadView :: Config -> Map String Node -> Effect View
loadView config seeds = do
  pending <- Ref.new { table: Map.empty, contacts: Map.delete config.nodeId seeds }
  config.storage.load \raw -> do
    view <- Ref.read pending
    { entry, table } <- maybe (throw "Invalid or duplicate membership record") pure
      (Membership.insertUnique view.table raw)
    let contacts = Membership.updateContact config.nodeId seeds view.contacts entry
    Ref.write { table, contacts } pending
  { table, contacts } <- Ref.read pending
  generation <- Membership.uuid
  pure { snapshot: Sync.initial generation table, contacts, health: Map.empty }

-- Opening a node never enrolls it. Bind TCP first so port zero can select
-- the same ephemeral port for both sockets. Clean up on partial startup.
open :: Config -> Aff Cluster
open config = generalBracket start
  { killed: \_ -> liftEffect <<< close, failed: \_ -> liftEffect <<< close
  , completed: \_ _ -> pure unit
  } pure
  where
  start = do
    let seed node = Tuple node.id (node { host = Membership.canonicalHost node.host })
        seeds = Map.fromFoldable (map seed config.seeds)
        validSeed node = Membership.validId node.id && Membership.validEndpoint node
    core <- liftEffect do
      unless (Membership.validId config.clusterId && Membership.validId config.nodeId) $
        throw "Invalid cluster or node ID"
      unless (Membership.validHost config.host && between 0 65535 config.port) $
        throw "Invalid cluster bind address"
      unless (all validSeed config.seeds && Map.size seeds == Array.length config.seeds) $
        throw "Invalid or duplicate cluster seed"
      view <- loadView config seeds >>= Ref.new
      session <- Sync.session { clusterId: config.clusterId, nodeId: config.nodeId }
        (_.snapshot <$> Ref.read view)
      queue <- Ref.new Gossip.empty
      closed <- Signal.empty
      pure { config, seeds, view, session, queue, closed }
    rotation <- liftEffect $ Ref.new
      { probe: config.nodeId, sync: config.nodeId, untilSync: 0, bootstrap: true }
    idle <- AVar.new unit
    tcp <- Tcp.listen config.host config.port core.session (merge core <<< Just)
    catchError (do
      number <- liftEffect $ Tcp.port tcp
      udp <- Udp.listen config.host number config.clusterId config.nodeId core.queue (merge core Nothing)
      pure (Cluster { core, tcp, udp, port: number, rotation, idle }))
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

-- Only a successful batch may affect membership, contacts or gossip.
commit :: Core -> Maybe Wire.SyncHeader -> View -> Membership.Update -> Effect Unit
commit core source old update@{ changes } = unless (Array.null changes) do
  snapshot <- Sync.record source old.snapshot update
  core.config.storage.save changes
  let contacts = foldl (Membership.updateContact core.config.nodeId core.seeds) old.contacts changes
      health = foldl (\acc entry -> Map.delete entry.id acc) old.health changes
  Ref.modify_ (Gossip.enqueue changes) core.queue
  Ref.write { snapshot, contacts, health } core.view

merge :: Core -> Maybe Wire.SyncHeader -> Membership -> Effect Unit
merge core source incoming = unless (Map.isEmpty incoming) do
  ensureOpen core
  view <- Ref.read core.view
  commit core source view (Membership.merge view.snapshot.table incoming)

change :: Cluster -> String -> Maybe Membership.Endpoint -> Effect Unit
change (Cluster c) id endpoint = do
  ensureOpen c.core
  view <- Ref.read c.core.view
  either throw (commit c.core Nothing view) (Membership.change id endpoint view.snapshot.table)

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
  pure (Array.mapMaybe member (Array.fromFoldable view.snapshot.table))

-- Track the two peer records for this round. A TCP batch may itself
-- announce a rejoin. A replacement from outside the round invalidates
-- further replies from that peer, even at the same address.
type Tracked = { node :: Node, expected :: Ref (Maybe Change) }

track :: Membership -> Node -> Effect Tracked
track table node = do
  expected <- Ref.new (Map.lookup node.id table)
  pure { node, expected }

unchanged :: Membership -> Tracked -> Effect Boolean
unchanged table peer = (_ == Map.lookup peer.node.id table) <$> Ref.read peer.expected

sync :: Core -> Tracked -> Tracked -> Aff Boolean
sync core probe target = do
  -- Only transport failures can use the fallback seed. Propagate local
  -- storage errors to the caller of gossip.
  failure <- liftEffect (Ref.new Nothing)
  let failed err = Ref.write (Just err) failure *> throwException err
      applyBatch source incoming = do
        ensureOpen core
        view <- Ref.read core.view
        valid <- unchanged view.snapshot.table target
        unless valid (throw "Cluster sync peer replaced")
        keepProbe <- unchanged view.snapshot.table probe
        let update = Membership.merge view.snapshot.table incoming
            follow peer = Ref.write (Map.lookup peer.node.id update.table) peer.expected
        catchException failed (commit core (Just source) view update)
        follow target
        when keepProbe (follow probe)
      exchange node = do
        view <- liftEffect (Ref.read core.view)
        valid <- liftEffect (unchanged view.snapshot.table target)
        if not valid then pure false
        else do
          result <- attempt (Tcp.request node core.session applyBatch)
          liftEffect (Ref.read failure) >>= traverse_ throwError
          pure (isRight result)
  complete <- exchange target.node
  case Map.lookup target.node.id core.seeds of
    Just seed | not complete && seed /= target.node -> exchange seed
    _ -> pure complete

recordHealth :: Core -> Node -> Reachability -> Effect Unit
recordHealth core peer outcome = Ref.modify_ update core.view
  where
  update view = case Map.lookup peer.id view.snapshot.table of
    Just entry | entry.host == peer.host && entry.port == peer.port ->
      view { health = Map.insert peer.id outcome view.health }
    _ -> view

-- Rotate the two cursors independently so periodic sync reaches every peer
-- even when the number of peers divides the sync interval.
advance :: Rotation -> Node -> Maybe Node -> Boolean -> Effect Rotation
advance rotation peer target synced = case target of
  Nothing -> pure (rotation { probe = peer.id, untilSync = rotation.untilSync - 1 })
  Just node -> do
    let bootstrap = rotation.bootstrap && not synced
    untilSync <- if bootstrap then randomInt 0 3 else pure 29
    pure { probe: peer.id, sync: node.id, untilSync, bootstrap }

roundTrip :: Cluster -> Aff Unit
roundTrip (Cluster c) = do
  before <- liftEffect (Ref.read c.core.view)
  rotation <- liftEffect (Ref.read c.rotation)
  let next cursor = Membership.nextPeer cursor before.contacts
  for_ (next rotation.probe) \peer -> do
    let target = if rotation.untilSync == 0 then next rotation.sync else Nothing
    probed <- liftEffect (track before.snapshot.table peer)
    remote <- liftEffect (traverse (track before.snapshot.table) target)
    let exchange = maybe (pure false) (sync c.core probed) remote
    Tuple probe complete <- sequential $
      Tuple <$> parallel (Udp.probe c.udp peer) <*> parallel exchange
    liftEffect do
      ensureOpen c.core
      current <- Ref.read c.core.view
      validProbe <- unchanged current.snapshot.table probed
      validSync <- maybe (pure false) (unchanged current.snapshot.table) remote
      when (validProbe && probe.sent) do
        for_ probe.reply (merge c.core Nothing)
        recordHealth c.core peer (if isJust probe.reply then Reachable else Unreachable)
      advance rotation peer target (complete && validSync) >>= flip Ref.write c.rotation

-- The caller sets the tick frequency. Overlapping ticks are skipped.
gossip :: Cluster -> Aff Unit
gossip cluster@(Cluster c) = do
  liftEffect (ensureOpen c.core)
  let release = traverse_ (\_ -> liftEffect (void (Signal.tryPut unit c.idle)))
      run _ = do
        result <- parOneOf [ attempt (roundTrip cluster), AVar.read c.core.closed $> pure unit ]
        either throwError pure result
  bracket (AVar.tryTake c.idle) release (traverse_ run)
