module Cluster
  ( Cluster, Config, Storage, Change, Node, Member, Reachability(..)
  , open, close, port, join, remove, members, gossip
  ) where

import Prelude

import Cluster.Gossip as Gossip
import Cluster.Membership (Membership)
import Cluster.Membership as Membership
import Cluster.Merkle as Merkle
import Cluster.Reconcile as Reconcile
import Cluster.RevisionSum as RevisionSum
import Cluster.Sync as Sync
import Cluster.Tcp as Tcp
import Cluster.Udp as Udp
import Control.Parallel (parOneOf)
import Data.Array as Array
import Data.Either (either)
import Data.Foldable (all, foldl, for_, traverse_)
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..), fromMaybe, isJust, maybe)
import Data.Tuple (Tuple(..))
import Effect (Effect)
import Effect.AVar (AVar)
import Effect.AVar as Signal
import Effect.Aff (Aff, attempt, bracket, catchError, generalBracket, throwError)
import Effect.Aff.AVar as AVar
import Effect.Class (liftEffect)
import Effect.Exception (Error, catchException, throw, throwException)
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
  { index :: Reconcile.Index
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
  pending <- Ref.new { index: Reconcile.empty, contacts: Map.delete config.nodeId seeds }
  config.storage.load \raw -> do
    view <- Ref.read pending
    { entry, index } <- maybe (throw "Invalid or duplicate membership record") pure
      (Reconcile.restore raw view.index)
    let contacts = Membership.updateContact config.nodeId seeds view.contacts entry
    Ref.write { index, contacts } pending
  { index, contacts } <- Ref.read pending
  pure { index, contacts, health: Map.empty }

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
      let session =
            { local: { clusterId: config.clusterId, nodeId: config.nodeId }
            , current: _.index <$> Ref.read view
            }
      queue <- Ref.new Gossip.empty
      closed <- Signal.empty
      pure { config, seeds, view, session, queue, closed }
    rotation <- liftEffect $ Ref.new
      { probe: config.nodeId, sync: config.nodeId, untilSync: 0, bootstrap: true }
    idle <- AVar.new unit
    tcp <- Tcp.listen config.host config.port core.session (merge core)
    catchError (do
      number <- liftEffect $ Tcp.port tcp
      udp <- Udp.listen config.host number core.session core.queue (merge core) (Just (callBack core))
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
commit core old update@{ changes } = unless (Array.null changes) do
  let index = Reconcile.update update old.index
  core.config.storage.save changes
  let contacts = foldl (Membership.updateContact core.config.nodeId core.seeds) old.contacts changes
      health = foldl (\acc entry -> Map.delete entry.id acc) old.health changes
  Ref.modify_ (Gossip.enqueue changes) core.queue
  Ref.write { index, contacts, health } core.view

merge :: Core -> Membership -> Effect Unit
merge core incoming = unless (Map.isEmpty incoming) do
  ensureOpen core
  view <- Ref.read core.view
  commit core view (Membership.merge view.index.table incoming)

change :: Cluster -> String -> Maybe Membership.Endpoint -> Effect Unit
change (Cluster c) id endpoint = do
  ensureOpen c.core
  view <- Ref.read c.core.view
  either throw (commit c.core view) (Membership.change id endpoint view.index.table)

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
  pure (Array.mapMaybe member (Array.fromFoldable view.index.table))

-- Follow a rejoin learned from this round's UDP reply or TCP batches.
-- An external replacement invalidates the round even at the same address.
type Tracked = { node :: Node, expected :: Ref (Maybe Change) }

track :: Membership -> Node -> Effect Tracked
track table node = do
  expected <- Ref.new (Map.lookup node.id table)
  pure { node, expected }

unchanged :: Membership -> Tracked -> Effect Boolean
unchanged table peer = (_ == Map.lookup peer.node.id table) <$> Ref.read peer.expected

accept :: Core -> Tracked -> View -> Membership -> Effect Unit
accept core target view incoming = unless (Map.isEmpty incoming) do
  let update = Membership.merge view.index.table incoming
  commit core view update
  Ref.write (Map.lookup target.node.id update.table) target.expected

applyTracked :: Core -> Tracked -> (Error -> Effect Unit) -> Sync.Apply
applyTracked core target failed incoming = do
  ensureOpen core
  view <- Ref.read core.view
  valid <- unchanged view.index.table target
  unless valid (throw "Cluster sync peer replaced")
  catchException failed (accept core target view incoming)

-- An implicit invitation has no extra challenge. Only dial the current
-- contact for this ID, including a configured seed during bootstrap.
callBack :: Core -> Udp.Callback
callBack core peer nonce = do
  ensureOpen core
  view <- Ref.read core.view
  case Map.lookup peer.id view.contacts of
    Just node | node.port == peer.port && Membership.sameHost node.host peer.host -> do
      target <- track view.index.table node
      pure (Just (Tcp.requestWithNonce core.config.host nonce node core.session
        (applyTracked core target throwException)))
    _ -> pure Nothing

currentPeer :: Core -> Tracked -> Effect Boolean
currentPeer core target = do
  ensureOpen core
  view <- Ref.read core.view
  valid <- unchanged view.index.table target
  pure (valid && Map.lookup target.node.id view.contacts == Just target.node)

-- Transport failures can retry directly. A local storage failure must
-- escape the tick without another attempt in either direction.
exchange :: Core -> Tracked -> (Sync.Apply -> Aff Boolean) -> Aff Boolean
exchange core target start = do
  valid <- liftEffect (currentPeer core target)
  if not valid then pure false
  else do
    failure <- liftEffect (Ref.new Nothing)
    let failed err = Ref.write (Just err) failure *> throwException err
    result <- attempt (start (applyTracked core target failed))
    liftEffect (Ref.read failure) >>= traverse_ throwError
    pure (either (const false) identity result)

direct :: Core -> Tracked -> Aff Boolean
direct core target = do
  let request node = exchange core target \apply -> Tcp.request node core.session apply $> true
  complete <- request target.node
  case Map.lookup target.node.id core.seeds of
    Just seed | not complete && seed /= target.node -> request seed
    _ -> pure complete

recordHealth :: Core -> Node -> Reachability -> Effect Unit
recordHealth core peer outcome = Ref.modify_ update core.view
  where
  update view = case Map.lookup peer.id view.index.table of
    Just entry | entry.host == peer.host && entry.port == peer.port ->
      view { health = Map.insert peer.id outcome view.health }
    _ -> view

-- A scheduled check uses this tick's heartbeat. Only consume the next
-- ordinary turn if the scheduled peer was also due for a health check.
advance :: Rotation -> Maybe Node -> Node -> Boolean -> Effect Rotation
advance rotation ordinary peer synced
  | rotation.untilSync > 0 = pure (rotation { probe = peer.id, untilSync = rotation.untilSync - 1 })
  | otherwise = do
    let bootstrap = rotation.bootstrap && not synced
        probe = if ordinary == Just peer then peer.id else rotation.probe
    untilSync <- if bootstrap then randomInt 0 3 else pure 29
    pure { probe, sync: peer.id, untilSync, bootstrap }

-- Register before sending a scheduled check. Finish or discard the
-- invitation before any direct retry, including when the UDP reply is lost.
probePeer :: Cluster -> Tracked -> String -> Maybe Tcp.Invitation ->
  Aff { sent :: Boolean, replied :: Boolean, complete :: Boolean }
probePeer (Cluster c) target nonce invitation = do
  let core = c.core
  result <- Udp.probe c.udp target.node (isJust invitation) nonce
  root <- liftEffect do
    ensureOpen core
    view <- Ref.read core.view
    valid <- unchanged view.index.table target
    case result.reply of
      Just reply | valid && result.sent -> accept core target view reply.changes $> reply.root
      _ -> pure Nothing
  complete <- case invitation, root of
    Just pending, Just remote -> do
      latest <- liftEffect core.session.current
      if (Merkle.summary latest.tree).digest == remote.digest then pure true
      else if remote.reverse && RevisionSum.compare remote.sum latest.sum == GT then
        exchange core target \apply -> Tcp.awaitReverse pending \incoming -> do
          valid <- liftEffect (currentPeer core target)
          unless valid (liftEffect (throw "Cluster sync peer replaced"))
          incoming.run apply
      else pure false
    _, _ -> pure false
  pure { sent: result.sent, replied: isJust result.reply, complete }

roundTrip :: Cluster -> Aff Unit
roundTrip cluster@(Cluster c) = do
  before <- liftEffect (Ref.read c.core.view)
  rotation <- liftEffect (Ref.read c.rotation)
  let ordinary = Membership.nextPeer rotation.probe before.contacts
      scheduled = rotation.untilSync == 0
      selected = if scheduled then Membership.nextPeer rotation.sync before.contacts else ordinary
  for_ selected \peer -> do
    target <- liftEffect (track before.index.table peer)
    nonce <- liftEffect Udp.newNonce
    let check = probePeer cluster target nonce
    result <- if scheduled then Tcp.withInvitation c.tcp peer nonce (check <<< Just) else check Nothing
    complete <- if scheduled && not result.complete then direct c.core target else pure result.complete
    liftEffect do
      ensureOpen c.core
      current <- Ref.read c.core.view
      valid <- unchanged current.index.table target
      when (valid && result.sent) $
        recordHealth c.core peer (if result.replied then Reachable else Unreachable)
      advance rotation ordinary peer (complete && valid) >>= flip Ref.write c.rotation

-- The caller sets the tick frequency. Overlapping ticks are skipped.
gossip :: Cluster -> Aff Unit
gossip cluster@(Cluster c) = do
  liftEffect (ensureOpen c.core)
  let release = traverse_ (\_ -> liftEffect (void (Signal.tryPut unit c.idle)))
      run _ = do
        result <- parOneOf [ attempt (roundTrip cluster), AVar.read c.core.closed $> pure unit ]
        either throwError pure result
  bracket (AVar.tryTake c.idle) release (traverse_ run)
