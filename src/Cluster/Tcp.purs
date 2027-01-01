module Cluster.Tcp (Listener, listen, port, close, request) where

import Prelude

import Cluster.Frame as Frame
import Cluster.Membership (Membership, Node)
import Cluster.Sync as Sync
import Data.Either (Either(..), either)
import Data.Foldable (traverse_)
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..), isJust)
import Data.Nullable (Nullable, toMaybe)
import Effect (Effect)
import Effect.AVar as Signal
import Effect.Aff (Aff, bracket, effectCanceler, makeAff, runAff_, throwError)
import Effect.Aff.AVar as AVar
import Effect.Class (liftEffect)
import Effect.Exception (Error, catchException, error, throw)
import Effect.Ref (Ref)
import Effect.Ref as Ref
import Effect.Uncurried (EffectFn1, mkEffectFn1)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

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
foreign import onReadable :: Socket -> Effect Unit -> Effect Unit
foreign import onEnd :: Socket -> Effect Unit -> Effect Unit
foreign import read :: Socket -> Int -> Effect (Nullable Uint8Array)
foreign import buffered :: Socket -> Effect Int
foreign import onDrain :: Socket -> Effect Unit -> Effect Unit
foreign import write :: Socket -> Uint8Array -> Effect Boolean
foreign import finish :: Socket -> Effect Unit
foreign import destroy :: Socket -> Effect Unit
foreign import destroyed :: Socket -> Effect Boolean
foreign import idle :: Socket -> Int -> Effect Unit -> Effect Unit
foreign import defer :: Effect Unit -> Effect Unit
foreign import after :: Int -> Effect Unit -> Effect Timer
foreign import cancel :: Timer -> Effect Unit

-- Read exactly one frame at a time in paused mode. Bun buffers fragments
-- and applies backpressure while a batch is being checked and saved.
transfer :: Socket -> Maybe Node -> Effect Unit -> Sync.Session -> (Membership -> Effect Unit) -> Aff Unit
transfer socket peer release context applyBatch = do
  readable <- AVar.empty
  writable <- AVar.empty
  let ready = void (Signal.tryPut unit writable)
      ended = error "Incomplete cluster exchange"
      failed err = Signal.kill err readable *> Signal.kill err writable
      expire = failed (error "Cluster sync timed out") *> destroy socket
      ensureOpen = do
        closed <- destroyed socket
        when closed (throw "Cluster socket closed")
      exact n = do
        chunk <- liftEffect (ensureOpen *> read socket n)
        case toMaybe chunk of
          Nothing -> AVar.take readable *> exact n
          Just bytes | Bytes.length bytes == n -> pure bytes
          _ -> throwError ended
      lengthOfFrame = exact 4 >>= liftEffect <<< Frame.size
      receive = do
        size <- lengthOfFrame
        when (size == 0) (throwError ended)
        exact size
      send payload = do
        liftEffect do
          ensureOpen
          accepted <- Frame.encode payload >>= write socket
          if not accepted then onDrain socket ready
          else if isJust payload then defer ready
          else ready
        AVar.take writable
      expectEnd = do
        n <- lengthOfFrame
        trailing <- liftEffect (buffered socket)
        unless (n == 0 && trailing == 0) (throwError (error "Unexpected data at end of sync"))
  liftEffect do
    onError socket (mkEffectFn1 failed)
    deadline <- after 120000 expire
    onClose socket (cancel deadline *> release *> failed ended)
    idle socket 10000 expire
    onReadable socket (void (Signal.tryPut unit readable))
    onEnd socket (Signal.kill ended readable)
  case peer of
    Nothing -> pure unit
    Just target -> do
      liftEffect (connect socket target.host target.port ready)
      AVar.take writable
  Sync.exchange { send: send <<< Just, receive } context (_.id <$> peer) applyBatch
  -- The initiator waits for confirmation that the peer committed its last batch.
  if isJust peer then send Nothing *> expectEnd else expectEnd *> send Nothing

newtype Listener = Listener { server :: Server, active :: Ref (Map Int Socket) }

port :: Listener -> Effect Int
port (Listener l) = boundPort l.server

close :: Listener -> Effect Unit
close (Listener l) = do
  stop l.server
  Ref.read l.active >>= traverse_ destroy

listen :: String -> Int -> Sync.Session -> (Membership -> Effect Unit) -> Aff Listener
listen host number context applyBatch = makeAff \done -> do
  active <- Ref.new Map.empty
  serial <- Ref.new 0
  let accept socket = do
        clients <- Ref.read active
        if Map.size clients >= 16 then destroy socket
        else do
          key <- Ref.modify (_ + 1) serial
          Ref.modify_ (Map.insert key socket) active
          let release = Ref.modify_ (Map.delete key) active
          runAff_ (either (const (destroy socket)) (const (finish socket)))
            (transfer socket Nothing release context applyBatch)
  server <- newServer (mkEffectFn1 accept)
  let listener = Listener { server, active }
      failed = done <<< Left
  onServerError server (mkEffectFn1 failed)
  catchException failed (bindServer server host number (done (Right listener)))
  pure (effectCanceler (close listener))

request :: Node -> Sync.Session -> (Membership -> Effect Unit) -> Aff Unit
request peer context applyBatch =
  bracket (liftEffect newSocket) (liftEffect <<< destroy) \socket ->
    transfer socket (Just peer) (pure unit) context applyBatch
