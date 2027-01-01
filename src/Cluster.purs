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
import Control.Parallel (parOneOf)
import Data.Array as Array
import Data.Either (either, hush)
import Data.Foldable (all, foldl, for_, traverse_)
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..), fromMaybe, isJust, maybe)
import Data.Tuple (Tuple(..))
import Effect (Effect)
import Effect.AVar (AVar)
import Effect.AVar as Signal
import Effect.Aff (Aff, attempt, bracket, catchError, generalBracket, parallel, sequential, throwError)
import Effect.Aff.AVar as AVar
import Effect.Class (liftEffect)
import Effect.Exception (throw)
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
  { table :: Membership
  , contacts :: Map String Node
  , health :: Map String Reachability
  }

type Core =
  { config :: Config
  , seeds :: Map String Node
  , view :: Ref View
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

identityOf :: Config -> Sync.Identity
identityOf { clusterId, nodeId } = { clusterId, nodeId }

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
  pure { table, contacts, health: Map.empty }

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
      queue <- Ref.new Gossip.empty
      closed <- Signal.empty
      pure { config, seeds, view, queue, closed }
    rotation <- liftEffect $ Ref.new
      { probe: config.nodeId, sync: config.nodeId, untilSync: 0, bootstrap: true }
    idle <- AVar.new unit
    let current = _.table <$> Ref.read core.view
    tcp <- Tcp.listen config.host config.port (identityOf config) current \changes ->
      merge core changes *> current
    catchError (do
      number <- liftEffect $ Tcp.port tcp
      udp <- Udp.listen config.host number config.clusterId config.nodeId core.queue (merge core)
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
commit :: Core -> View -> Membership.Update -> Effect Unit
commit core old { table, changes } = unless (Array.null changes) do
  core.config.storage.save changes
  let contacts = foldl (Membership.updateContact core.config.nodeId core.seeds) old.contacts changes
      health = foldl (\acc entry -> Map.delete entry.id acc) old.health changes
  Ref.modify_ (Gossip.enqueue changes) core.queue
  Ref.write { table, contacts, health } core.view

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

-- A configured address is an alternate route, never an administrative
-- change. The peer must still identify the expected cluster and node.
sync :: Core -> Membership -> Node -> Aff (Maybe Membership)
sync core table peer = do
  let exchange target = hush <$> attempt (Tcp.request target (identityOf core.config) table)
  response <- exchange peer
  case response, Map.lookup peer.id core.seeds of
    Nothing, Just seed | seed /= peer -> exchange seed
    _, _ -> pure response

recordHealth :: Core -> Node -> Reachability -> Effect Unit
recordHealth core peer outcome = Ref.modify_ update core.view
  where
  update view = case Map.lookup peer.id view.table of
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
        full = maybe (pure Nothing) (sync c.core before.table) target
    Tuple probe response <- sequential $
      Tuple <$> parallel (Udp.probe c.udp peer) <*> parallel full
    liftEffect do
      ensureOpen c.core
      current <- Ref.read c.core.view
      -- Check both replies before applying either. A rejoin in one reply
      -- must not invalidate the other, but an external replacement must.
      let unchanged node = Map.lookup node.id before.table == Map.lookup node.id current.table
          accepted = if all unchanged target then response else Nothing
          probed = unchanged peer && probe.sent
          delta = if probed then probe.reply else Nothing
          incoming = case accepted, delta of
            Just table, Just changes -> (Membership.merge table changes).table
            Just table, _ -> table
            _, _ -> fromMaybe Map.empty delta
      commit c.core current (Membership.merge current.table incoming)
      when probed $ recordHealth c.core peer (if isJust delta then Reachable else Unreachable)
      advance rotation peer target (isJust accepted) >>= flip Ref.write c.rotation

-- The caller sets the tick frequency. Overlapping ticks are skipped.
gossip :: Cluster -> Aff Unit
gossip cluster@(Cluster c) = do
  liftEffect (ensureOpen c.core)
  let release = traverse_ (\_ -> liftEffect (void (Signal.tryPut unit c.idle)))
      run _ = do
        result <- parOneOf [ attempt (roundTrip cluster), AVar.read c.core.closed $> pure unit ]
        either throwError pure result
  bracket (AVar.tryTake c.idle) release (traverse_ run)
