module Cluster.Tcp (Listener, listen, port, close, request) where

import Prelude

import Cluster.Frame as Frame
import Cluster.Membership (Membership, Node)
import Cluster.Sync as Sync
import Cluster.Wire as Wire
import Data.Either (Either(..))
import Data.Foldable (traverse_)
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Effect (Effect)
import Effect.Aff (Aff, bracket, effectCanceler, makeAff)
import Effect.Class (liftEffect)
import Effect.Exception (Error, catchException, error, throw)
import Effect.Ref (Ref)
import Effect.Ref as Ref
import Effect.Uncurried (EffectFn1, mkEffectFn1)
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)

foreign import data Server :: Type
foreign import data Socket :: Type
foreign import data Timer :: Type

foreign import newServer :: EffectFn1 Socket Unit -> Effect Server
foreign import bindServer :: Server -> String -> Int -> Effect Unit -> Effect Unit
foreign import onServerError :: Server -> EffectFn1 Error Unit -> Effect Unit
foreign import boundPort :: Server -> Effect Int
foreign import stop :: Server -> Effect Unit

foreign import newSocket :: Effect Socket
foreign import connect :: Socket -> String -> Int -> Effect Unit -> Effect Unit
foreign import onError :: Socket -> EffectFn1 Error Unit -> Effect Unit
foreign import onClose :: Socket -> Effect Unit -> Effect Unit
foreign import onData :: Socket -> EffectFn1 Uint8Array Unit -> Effect Unit
foreign import onDrain :: Socket -> Effect Unit -> Effect Unit
foreign import write :: Socket -> Uint8Array -> Effect Boolean
foreign import finish :: Socket -> Effect Unit
foreign import destroy :: Socket -> Effect Unit
foreign import destroyed :: Socket -> Effect Boolean
foreign import idle :: Socket -> Int -> Effect Unit -> Effect Unit
foreign import defer :: Effect Unit -> Effect Unit
foreign import after :: Int -> Effect Unit -> Effect Timer
foreign import cancel :: Timer -> Effect Unit

-- Continued progress may extend an exchange beyond the idle timeout, but
-- even a trickle of data cannot occupy one of the inbound slots forever.
watch :: Socket -> Effect Unit -> Effect Unit -> Effect Unit
watch socket expire release = do
  deadline <- after 120000 expire
  onClose socket (cancel deadline *> release)
  idle socket 10000 expire

sendHeader :: Socket -> Wire.SyncHeader -> Effect Unit
sendHeader socket header = do
  bytes <- encode Wire.syncHeaderCodec header
  void (Frame.encode (Just bytes) >>= write socket)

-- Bun's node:net queues the whole write even when it returns false. Wait
-- for drain before pulling another batch. Yield between ready writes too,
-- so a large exchange does not block the UDP listener.
send :: Socket -> Sync.Snapshot -> Wire.SyncHeader -> Effect Unit -> Effect Unit
send socket snapshot peer sent = do
  source <- Sync.outgoing snapshot peer
  let pump _ = catchException (const (destroy socket)) do
        closed <- destroyed socket
        unless closed do
          payload <- source
          ready <- Frame.encode payload >>= write socket
          case payload of
            Nothing -> sent
            Just _ | ready -> defer (pump unit)
            Just _ -> onDrain socket (pump unit)
  pump unit

newtype Listener = Listener { server :: Server, active :: Ref (Map Int Socket) }

port :: Listener -> Effect Int
port (Listener l) = boundPort l.server

close :: Listener -> Effect Unit
close (Listener l) = do
  stop l.server
  Ref.read l.active >>= traverse_ destroy

-- Exchange cursors before the first batch. Only a complete upload starts
-- the return stream, using the same view that supplied our watermark.
listen :: String -> Int -> Sync.Session -> (Wire.SyncHeader -> Membership -> Effect Unit) -> Aff Listener
listen host number context applyBatch = makeAff \done -> do
  active <- Ref.new Map.empty
  serial <- Ref.new 0
  let accept socket = do
        let abort = const (destroy socket)
        onError socket (mkEffectFn1 abort)
        clients <- Ref.read active
        if Map.size clients >= 16 then destroy socket
        else catchException abort do
          key <- Ref.modify (_ + 1) serial
          Ref.modify_ (Map.insert key socket) active
          watch socket (destroy socket) (Ref.modify_ (Map.delete key) active)
          let begin peer = do
                local <- Sync.offer context peer.sender
                sendHeader socket local.header
                pure do
                  Sync.complete context local.header peer
                  send socket local.snapshot peer (finish socket)
          sink <- Sync.incoming context.local Nothing begin applyBatch
          receive <- Frame.reader sink.accept sink.finish
          onData socket $ mkEffectFn1 \chunk -> catchException abort do
            closed <- destroyed socket
            unless closed (receive chunk)
  server <- newServer (mkEffectFn1 accept)
  let listener = Listener { server, active }
      failed = done <<< Left
  onServerError server (mkEffectFn1 failed)
  catchException failed (bindServer server host number (done (Right listener)))
  pure (effectCanceler (close listener))

-- Allocate the client before connect so cancellation covers dialing, all
-- writes (including a suspended drain) and the response.
request :: Node -> Sync.Session -> (Wire.SyncHeader -> Membership -> Effect Unit) -> Aff Unit
request peer context applyBatch =
  bracket (liftEffect newSocket) (liftEffect <<< destroy) \socket -> makeAff \done -> do
    local <- Sync.offer context peer.id
    sent <- Ref.new false
    let failed err = destroy socket *> done (Left err)
        uploaded = do
          ready <- Ref.read sent
          unless ready (throw "Unexpected response during cluster upload")
        begin remote = do
          send socket local.snapshot remote (Ref.write true sent)
          pure do
            uploaded
            Sync.complete context local.header remote
            done (Right unit)
    sink <- Sync.incoming context.local (Just peer.id) begin \remote batch ->
      uploaded *> applyBatch remote batch
    receive <- Frame.reader sink.accept sink.finish
    onError socket (mkEffectFn1 failed)
    watch socket (failed (error "Cluster sync timed out")) (failed (error "Incomplete cluster response"))
    onData socket $ mkEffectFn1 \chunk -> catchException failed do
      closed <- destroyed socket
      unless closed (receive chunk)
    catchException failed (connect socket peer.host peer.port (catchException failed (sendHeader socket local.header)))
    pure (effectCanceler (destroy socket))
