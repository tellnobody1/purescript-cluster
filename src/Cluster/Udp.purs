module Cluster.Udp (Listener, Callback, listen, close, probe, invite) where

import Prelude

import Cluster.Gossip as Gossip
import Cluster.Membership (Change, Membership, Node, fromChanges, sameHost, validId)
import Cluster.Merkle as Merkle
import Cluster.RevisionSum as RevisionSum
import Cluster.Sync (Session)
import Cluster.Wire (Heartbeat, Kind(..), RootReply, heartbeatCodec)
import Control.Parallel (parOneOf)
import Control.Promise (Promise, toAffE)
import Data.Array as Array
import Data.Foldable (for_)
import Data.Map as Map
import Data.Maybe (Maybe(..), isJust)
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
foreign import uuid :: Effect String
foreign import now :: Effect Number

type Reply = { changes :: Membership, root :: Maybe RootReply, nonce :: String }
type Offer = { peer :: Node, expected :: Maybe Change, nonce :: String, ticket :: String, expires :: Number }
type Callback = Node -> String -> Aff Unit
type Pending = { peer :: Node, nonce :: String, requestRoot :: Boolean, reply :: Signal.AVar Reply }
type Context =
  { session :: Session, pending :: Ref (Maybe Pending), queue :: Ref Gossip.Queue
  , offers :: Ref (Array Offer), callback :: Maybe Callback, running :: Ref Int, closed :: Signal.AVar Unit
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

validToken :: String -> Boolean
validToken token = String.length token == 36 && validId token

-- An offer authorizes a callback only to the UDP source that received
-- the ticket. Outstanding offers and concurrent callbacks are bounded.
limit :: Int
limit = 16

offer :: Context -> Node -> Maybe Change -> String -> Effect String
offer ctx peer expected nonce = do
  ticket <- uuid
  time <- now
  let grant = { ticket, peer, expected, nonce, expires: time + 1000.0 }
  Ref.modify_ (\xs -> Array.takeEnd limit (Array.snoc xs grant)) ctx.offers
  pure ticket

redeem :: Context -> Node -> String -> String -> Effect Unit
redeem ctx peer nonce ticket = for_ ctx.callback \callback -> do
  time <- now
  let matches grant = grant.ticket == ticket && grant.peer == peer && grant.nonce == nonce && grant.expires > time
  grants <- Ref.read ctx.offers
  for_ (Array.find matches grants) \grant -> do
    Ref.write (Array.filter (\g -> g.ticket /= ticket && g.expires > time) grants) ctx.offers
    count <- Ref.read ctx.running
    index <- ctx.session.current
    when (count < limit && Map.lookup peer.id index.table == grant.expected) do
      Ref.modify_ (_ + 1) ctx.running
      -- A failed dial must also win the race against shutdown and free its slot.
      runAff_ (\_ -> Ref.modify_ (_ - 1) ctx.running)
        (parOneOf [ apathize (callback peer ticket), AVar.read ctx.closed ])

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
              void (Signal.tryPut { changes, root, nonce: msg.nonce } p.reply)
    for_ (fromChanges msg.changes) \incoming -> case msg.kind of
      Probe -> merge incoming *> void (reply Ack)
      Ack -> accept incoming Nothing
      Check remote | Bytes.length remote.digest == 32 -> do
        merge incoming
        index <- ctx.session.current
        let digest = (Merkle.summary index.tree).digest
            newer = RevisionSum.compare index.sum remote.sum == GT
        ticket <- if isJust ctx.callback && newer && digest /= remote.digest
          then offer ctx peer (Map.lookup peer.id index.table) msg.nonce else pure ""
        void (reply (Checked { digest, sum: index.sum, ticket }))
      Checked root
        | Bytes.length root.digest == 32 && (root.ticket == "" || validToken root.ticket) ->
            accept incoming (Just root)
      Reverse ticket | validToken ticket && Array.null msg.changes -> redeem ctx peer msg.nonce ticket
      _ -> pure unit
  where
  local = ctx.session.local
  valid :: Heartbeat -> Boolean
  valid msg = msg.clusterId == local.clusterId && msg.recipient == local.nodeId &&
    msg.sender /= local.nodeId && validId msg.sender && validToken msg.nonce

listen :: String -> Int -> Session -> Ref Gossip.Queue -> (Membership -> Effect Unit) -> Maybe Callback -> Aff Listener
listen hostname port session queue merge callback = do
  pending <- liftEffect (Ref.new Nothing)
  offers <- liftEffect (Ref.new [])
  running <- liftEffect (Ref.new 0)
  closed <- AVar.empty
  let context = { session, queue, pending, offers, running, callback, closed }
      onData = mkEffectFn4 \socket bytes source addr ->
        catchException (const (pure unit)) (receive context merge socket bytes source addr)
  socket <- toAffE $ bindUdp { hostname, port, socket: { "data": onData, error: pure unit } }
  pure (Listener { socket, context })

close :: Listener -> Effect Unit
close (Listener l) = do
  void (Signal.tryPut unit l.context.closed)
  closeSocket l.socket

-- This control datagram never advances the gossip queue. A lost request
-- falls back to a normal connection from the probing peer.
invite :: Listener -> Node -> String -> String -> Effect Boolean
invite (Listener { socket, context }) peer nonce ticket = catchException (const (pure false)) do
  let { clusterId, nodeId } = context.session.local
      msg = { clusterId, sender: nodeId, recipient: peer.id, nonce, kind: Reverse ticket, changes: [] }
  case toMaybe (heartbeatCodec.encode msg) of
    Just bytes | Bytes.length bytes <= Gossip.maxDatagram -> send socket bytes peer.port peer.host
    _ -> pure false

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
        kind <- if requestRoot then do
          index <- liftEffect context.session.current
          pure (Check { digest: (Merkle.summary index.tree).digest, sum: index.sum })
          else pure Probe
        queued <- liftEffect $ catchException (const (pure false)) (transmit context socket peer nonce kind)
        ack <- parOneOf [ Just <$> AVar.read reply, delay (Milliseconds 350.0) $> Nothing ]
        pure { sent: sent || queued, reply: ack }
  bracket acquire release \_ -> ping false >>= case _ of
    { sent, reply: Nothing } -> ping sent
    result -> pure result
