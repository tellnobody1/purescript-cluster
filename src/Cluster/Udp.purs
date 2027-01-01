module Cluster.Udp (Listener, listen, close, probe) where

import Prelude

import Cluster.Gossip as Gossip
import Cluster.Membership (Membership, Node, fromChanges, sameHost, validId)
import Cluster.Merkle as Merkle
import Cluster.Sync (Session)
import Cluster.Wire (Heartbeat, Kind(..), heartbeatCodec)
import Control.Parallel (parOneOf)
import Control.Promise (Promise, toAffE)
import Data.Foldable (for_)
import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe)
import Data.String.CodeUnits as String
import Effect (Effect)
import Effect.AVar as Signal
import Effect.Aff (Aff, Milliseconds(..), bracket, delay)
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
foreign import uuid :: Effect String

type Reply = { changes :: Membership, digest :: Uint8Array }
type Pending = { peer :: Node, nonce :: String, requestRoot :: Boolean, reply :: Signal.AVar Reply }
type Context =
  { session :: Session, pending :: Ref (Maybe Pending), queue :: Ref Gossip.Queue
  }
newtype Listener = Listener { socket :: Socket, context :: Context }

transmit :: Context -> Socket -> Node -> String -> Kind -> Effect Boolean
transmit ctx socket peer nonce kind = do
  let { clusterId, nodeId } = ctx.session.local
      header = { clusterId, sender: nodeId, recipient: peer.id, nonce, kind, changes: [] }
  queue <- Ref.read ctx.queue
  case Gossip.packet header queue of
    Nothing -> pure false
    Just packet -> do
      sent <- send socket packet.bytes peer.port peer.host
      when sent (Ref.write packet.remaining ctx.queue)
      pure sent

-- Only a reply to the active probe can contribute state or change health.
receive :: Context -> (Membership -> Effect Unit) -> Socket -> Uint8Array -> Int -> String -> Effect Unit
receive ctx merge socket bytes port host = when (Bytes.length bytes <= Gossip.maxDatagram) do
  for_ (toMaybe (heartbeatCodec.decode bytes)) \msg -> when (valid msg) do
    for_ (fromChanges msg.changes) \incoming -> case msg.kind of
      Ack digest -> do
        pending <- Ref.read ctx.pending
        for_ pending \p ->
          when (msg.nonce == p.nonce && msg.sender == p.peer.id
            && Bytes.length digest == (if p.requestRoot then 32 else 0)
            && port == p.peer.port && sameHost host p.peer.host) $
            void (Signal.tryPut { changes: incoming, digest } p.reply)
      Probe requestRoot -> do
        merge incoming
        -- The reply must reflect changes carried by this very probe.
        digest <- if requestRoot then (_.digest <<< Merkle.summary <<< _.tree) <$> ctx.session.current
          else pure (Bytes.fromArray [])
        void (transmit ctx socket { id: msg.sender, host, port } msg.nonce (Ack digest))
  where
  local = ctx.session.local
  valid :: Heartbeat -> Boolean
  valid msg = msg.clusterId == local.clusterId && msg.recipient == local.nodeId &&
    msg.sender /= local.nodeId && validId msg.sender && String.length msg.nonce == 36 && validId msg.nonce

listen :: String -> Int -> Session -> Ref Gossip.Queue -> (Membership -> Effect Unit) -> Aff Listener
listen hostname port session queue merge = do
  pending <- liftEffect (Ref.new Nothing)
  let context = { session, queue, pending }
      onData = mkEffectFn4 \socket bytes source addr ->
        catchException (const (pure unit)) (receive context merge socket bytes source addr)
  socket <- toAffE $ bindUdp { hostname, port, socket: { "data": onData, error: pure unit } }
  pure (Listener { socket, context })

close :: Listener -> Effect Unit
close (Listener l) = closeSocket l.socket

-- Retry once before marking a peer unreachable. A single dropped packet
-- can lose either the probe or its ACK. If neither send was queued, there
-- is no evidence about the peer's health.
probe :: Listener -> Node -> Boolean -> Aff { sent :: Boolean, reply :: Maybe Reply }
probe (Listener { socket, context }) peer requestRoot = do
  nonce <- liftEffect uuid
  reply <- AVar.empty
  let acquire = liftEffect (Ref.write (Just { peer, nonce, requestRoot, reply }) context.pending)
      release _ = liftEffect (Ref.write Nothing context.pending)
      ping sent = do
        queued <- liftEffect $ catchException (const (pure false)) (transmit context socket peer nonce (Probe requestRoot))
        ack <- parOneOf [ Just <$> AVar.read reply, delay (Milliseconds 350.0) $> Nothing ]
        pure { sent: sent || queued, reply: ack }
  bracket acquire release \_ -> ping false >>= case _ of
    { sent, reply: Nothing } -> ping sent
    result -> pure result
