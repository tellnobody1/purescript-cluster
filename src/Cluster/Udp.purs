module Cluster.Udp (Listener, Callback, listen, close, newNonce, probe) where

import Prelude

import Cluster.Fingerprint as Fingerprint
import Cluster.Gossip as Gossip
import Cluster.Membership (Membership, Node, fromChanges, sameHost, validId)
import Cluster.Merkle as Merkle
import Cluster.RevisionSum as RevisionSum
import Cluster.Sync (Session)
import Cluster.Wire (Heartbeat, Kind(..), RootReply, heartbeatCodec)
import Control.Parallel (parOneOf)
import Control.Promise (Promise, toAffE)
import Data.Foldable (for_)
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..), isJust, maybe)
import Data.Nullable (toMaybe)
import Data.String.CodeUnits as String
import Effect (Effect)
import Effect.AVar as Signal
import Effect.Aff (Aff, Milliseconds(..), apathize, bracket, delay, runAff_)
import Effect.Aff.AVar as AVar
import Effect.Class (liftEffect)
import Effect.Exception (catchException)
import Effect.Ref (Ref)
import Effect.Ref as Ref
import Effect.Uncurried (EffectFn4, mkEffectFn4)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

foreign import data Socket :: Type
foreign import bindUdp ::
  { hostname :: String, port :: Int
  , socket :: { "data" :: EffectFn4 Socket Uint8Array Int String Unit, error :: Effect Unit }
  } -> Effect (Promise Socket)
foreign import closeSocket :: Socket -> Effect Unit
foreign import send :: Socket -> Uint8Array -> Int -> String -> Effect Boolean
foreign import newNonce :: Effect String

type Reply = { changes :: Membership, root :: Maybe RootReply }
type Callback = Node -> String -> Effect (Maybe (Aff Unit))
type Pending = { peer :: Node, nonce :: String, requestRoot :: Boolean, reply :: Signal.AVar Reply }
type Context =
  { session :: Session, pending :: Ref (Maybe Pending), queue :: Ref Gossip.Queue
  , callback :: Maybe Callback, running :: Ref (Map String String), closed :: Signal.AVar Unit
  }
newtype Listener = Listener { socket :: Socket, context :: Context }

preparePacket :: Context -> Node -> String -> Kind -> Effect (Maybe Gossip.Packet)
preparePacket ctx peer nonce kind = do
  let { clusterId, nodeId } = ctx.session.local
      header = { clusterId, sender: nodeId, recipient: peer.id, nonce, kind, changes: [] }
  Gossip.packet header <$> Ref.read ctx.queue

sendPacket :: Context -> Socket -> Node -> Gossip.Packet -> Effect Boolean
sendPacket ctx socket peer { message, remaining } =
  case toMaybe (heartbeatCodec.encode message) of
    Just bytes | Bytes.length bytes <= Gossip.maxDatagram -> do
      sent <- send socket bytes peer.port peer.host
      when sent (Ref.write remaining ctx.queue)
      pure sent
    _ -> pure false

transmit :: Context -> Socket -> Node -> String -> Kind -> Effect Boolean
transmit ctx socket peer nonce kind =
  preparePacket ctx peer nonce kind >>= maybe (pure false) (sendPacket ctx socket peer)

validNonce :: String -> Boolean
validNonce nonce = String.length nonce == 36 && validId nonce

-- Start TCP only after the reverse announcement has been queued.
respond :: Context -> Node -> String -> (Boolean -> Effect Boolean) -> Effect Unit
respond ctx peer nonce reply = do
  running <- Ref.read ctx.running
  task <- case ctx.callback of
    Just prepare -> prepare peer nonce
    Nothing -> pure Nothing
  case task, Map.lookup peer.id running of
    Just start, Nothing | Map.size running < 16 -> do
      sent <- reply true
      when sent do
        Ref.modify_ (Map.insert peer.id nonce) ctx.running
        runAff_ (\_ -> Ref.modify_ (Map.delete peer.id) ctx.running)
          (parOneOf [ apathize start, AVar.read ctx.closed ])
    Just _, Just active -> void (reply (active == nonce))
    _, _ -> void (reply false)

-- Only accept the exact reply kind expected by the outstanding probe.
-- Validate the whole datagram before merging even one gossip record.
receive :: Context -> (Membership -> Effect Unit) -> Socket -> Uint8Array -> Int -> String -> Effect Unit
receive ctx merge socket bytes port host = when (Bytes.length bytes <= Gossip.maxDatagram) do
  for_ (toMaybe (heartbeatCodec.decode bytes)) \msg -> when (valid msg) do
    let peer = { id: msg.sender, port, host }
        reply = transmit ctx socket peer msg.nonce
        accept changes root = do
          pending <- Ref.read ctx.pending
          for_ pending \p ->
            when (msg.nonce == p.nonce && msg.sender == p.peer.id
              && p.requestRoot == isJust root && port == p.peer.port && sameHost host p.peer.host) $
              void (Signal.tryPut { changes, root } p.reply)
    for_ (fromChanges msg.changes) \incoming -> case msg.kind of
      Probe -> merge incoming *> void (reply Ack)
      Ack -> accept incoming Nothing
      Check remote | Bytes.length remote.digest == 32 -> do
        before <- ctx.session.current
        merge incoming
        index <- ctx.session.current
        let digest = (Merkle.summary index.tree).digest
            newer = RevisionSum.compare index.sum remote.sum == GT
            -- A check cannot introduce or replace its own callback target.
            stable = not (Map.member peer.id incoming)
              || Map.lookup peer.id before.table == Map.lookup peer.id index.table
            checked reverse = Checked { digest, sum: index.sum, reverse }
        plan <- preparePacket ctx peer msg.nonce (checked false)
        for_ plan \packet -> do
          let changes = packet.message.changes
              dispatch reverse = sendPacket ctx socket peer
                (packet { message = packet.message { kind = checked reverse } })
          if newer && digest /= remote.digest && stable
            && Fingerprint.differsOutside index.fingerprint remote.fingerprint changes
            then respond ctx peer msg.nonce dispatch
            else void (dispatch false)
      Checked root | Bytes.length root.digest == 32 -> accept incoming (Just root)
      _ -> pure unit
  where
  local = ctx.session.local
  valid :: Heartbeat -> Boolean
  valid msg = msg.clusterId == local.clusterId && msg.recipient == local.nodeId &&
    msg.sender /= local.nodeId && validId msg.sender && validNonce msg.nonce

listen :: String -> Int -> Session -> Ref Gossip.Queue -> (Membership -> Effect Unit) -> Maybe Callback -> Aff Listener
listen hostname port session queue merge callback = do
  pending <- liftEffect (Ref.new Nothing)
  running <- liftEffect (Ref.new Map.empty)
  closed <- AVar.empty
  let context = { session, queue, pending, running, callback, closed }
      onData = mkEffectFn4 \socket bytes source addr ->
        catchException (const (pure unit)) (receive context merge socket bytes source addr)
  socket <- toAffE $ bindUdp { hostname, port, socket: { "data": onData, error: pure unit } }
  pure (Listener { socket, context })

close :: Listener -> Effect Unit
close (Listener l) = do
  void (Signal.tryPut unit l.context.closed)
  closeSocket l.socket

-- Retry once before marking a peer unreachable. A single dropped packet
-- can lose either the probe or its ACK. If neither send was queued, there
-- is no evidence about the peer's health.
probe :: Listener -> Node -> Boolean -> String -> Aff { sent :: Boolean, reply :: Maybe Reply }
probe (Listener { socket, context }) peer requestRoot nonce = do
  reply <- AVar.empty
  let acquire = liftEffect (Ref.write (Just { peer, nonce, requestRoot, reply }) context.pending)
      release _ = liftEffect (Ref.write Nothing context.pending)
      ping sent = do
        kind <- if requestRoot then do
          index <- liftEffect context.session.current
          pure (Check
            { digest: (Merkle.summary index.tree).digest, sum: index.sum, fingerprint: index.fingerprint })
          else pure Probe
        queued <- liftEffect $ catchException (const (pure false)) (transmit context socket peer nonce kind)
        ack <- parOneOf [ Just <$> AVar.read reply, delay (Milliseconds 350.0) $> Nothing ]
        pure { sent: sent || queued, reply: ack }
  bracket acquire release \_ -> ping false >>= case _ of
    { sent, reply: Nothing } -> ping sent
    result -> pure result
