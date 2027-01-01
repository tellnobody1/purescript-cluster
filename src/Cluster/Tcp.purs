module Cluster.Tcp (Listener, listen, port, close, request, requestWithNonce, Invitation, withInvitation, awaitReverse) where

import Prelude

import Cluster.Frame as Frame
import Cluster.Membership (Node, sameHost)
import Cluster.Sync as Sync
import Control.Parallel (parOneOf)
import Data.Either (Either(..), either)
import Data.Foldable (traverse_)
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Data.Nullable (Nullable, notNull, null, toMaybe)
import Effect (Effect)
import Effect.AVar as Signal
import Effect.Aff (Aff, Milliseconds(..), bracket, delay, effectCanceler, generalBracket, makeAff, runAff_, throwError)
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
foreign import remoteHost :: Socket -> Effect (Nullable String)
foreign import connect :: Socket -> String -> Int -> Nullable String -> Effect Unit -> Effect Unit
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
transfer :: Socket -> Maybe (Effect Unit -> Effect Unit) -> Effect Unit -> (Sync.Channel -> Aff Unit) -> Aff Unit
transfer socket dial release exchange = do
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
      receive = exact 4 >>= liftEffect <<< Frame.size >>= exact
      send payload = do
        liftEffect do
          ensureOpen
          accepted <- Frame.encode payload >>= write socket
          if accepted then defer ready else onDrain socket ready
        AVar.take writable
      checkEnd = do
        trailing <- liftEffect (buffered socket)
        unless (trailing == 0) (throwError (error "Unexpected data at end of sync"))
  liftEffect do
    onError socket (mkEffectFn1 failed)
    deadline <- after 120000 expire
    onClose socket (cancel deadline *> release *> failed ended)
    idle socket 10000 expire
    onReadable socket (void (Signal.tryPut unit readable))
    onEnd socket (Signal.kill ended readable)
  traverse_ (\start -> liftEffect (start ready) *> AVar.take writable) dial
  exchange { send, receive, checkEnd }

-- A tick can have one outstanding invitation. Hand the accepted socket
-- to that tick so its normal cancellation and storage errors still apply.
type Accepted = { socket :: Socket, incoming :: Sync.Incoming }
type Pending = { peer :: Node, nonce :: String, ready :: Signal.AVar Accepted }
newtype Invitation = Invitation { ready :: Signal.AVar Accepted, withdraw :: Effect Unit }

newtype Listener = Listener
  { server :: Server, active :: Ref (Map Int Socket), pending :: Ref (Maybe Pending) }

port :: Listener -> Effect Int
port (Listener l) = boundPort l.server

close :: Listener -> Effect Unit
close (Listener l) = do
  stop l.server
  Ref.read l.active >>= traverse_ destroy

listen :: String -> Int -> Sync.Session -> Sync.Apply -> Aff Listener
listen host number context applyBatch = makeAff \done -> do
  active <- Ref.new Map.empty
  serial <- Ref.new 0
  pending <- Ref.new Nothing
  let serve socket channel = do
        incoming <- Sync.accept channel context
        if incoming.nonce == "" then incoming.run applyBatch *> liftEffect (finish socket)
        else liftEffect do
          invitation <- Ref.read pending
          hostName <- toMaybe <$> remoteHost socket
          accepted <- case invitation, hostName of
            Just i, Just address
              | i.nonce == incoming.nonce && i.peer.id == incoming.sender && sameHost i.peer.host address ->
                  Signal.tryPut { socket, incoming } i.ready
            _, _ -> pure false
          unless accepted (throw "Unexpected reverse sync")
      accept socket = do
        clients <- Ref.read active
        if Map.size clients >= 16 then destroy socket
        else do
          key <- Ref.modify (_ + 1) serial
          Ref.modify_ (Map.insert key socket) active
          let release = Ref.modify_ (Map.delete key) active
          runAff_ (either (const (destroy socket)) pure)
            (transfer socket Nothing release (serve socket))
  server <- newServer (mkEffectFn1 accept)
  let listener = Listener { server, active, pending }
      failed = done <<< Left
  onServerError server (mkEffectFn1 failed)
  catchException failed (bindServer server host number (done (Right listener)))
  pure (effectCanceler (close listener))

request :: Node -> Sync.Session -> Sync.Apply -> Aff Unit
request = initiate null ""

-- A callback must originate from the same host as the UDP response.
requestWithNonce :: String -> String -> Node -> Sync.Session -> Sync.Apply -> Aff Unit
requestWithNonce host = initiate (notNull host)

-- Either side may send the final acknowledgment. Flush it on success.
initiate :: Nullable String -> String -> Node -> Sync.Session -> Sync.Apply -> Aff Unit
initiate source nonce peer context applyBatch = generalBracket (liftEffect newSocket)
  { killed: \_ -> liftEffect <<< destroy, failed: \_ -> liftEffect <<< destroy
  , completed: \_ -> liftEffect <<< finish
  } \socket -> transfer socket (Just (connect socket peer.host peer.port source)) (pure unit)
       (\channel -> Sync.initiate channel context peer.id nonce applyBatch)

-- A TCP opening may overtake the UDP reply. Hold at most one verified
-- opening and discard it unless this check explicitly claims it.
withInvitation :: forall a. Listener -> Node -> String -> (Invitation -> Aff a) -> Aff a
withInvitation (Listener l) peer nonce use = do
  ready <- AVar.empty
  let register = liftEffect (Ref.write (Just { peer, nonce, ready }) l.pending)
      withdraw = Ref.write Nothing l.pending
      release _ = liftEffect do
        withdraw
        Signal.tryTake ready >>= traverse_ (destroy <<< _.socket)
  bracket register release \_ -> use (Invitation { ready, withdraw })

-- Only the handoff has a short timeout. After a verified opening arrives,
-- a multi-frame repair gets the same deadlines as a direct connection.
awaitReverse :: Invitation -> (Sync.Incoming -> Aff Unit) -> Aff Boolean
awaitReverse (Invitation { ready, withdraw }) handle = do
  parOneOf [ void (AVar.read ready), delay (Milliseconds 350.0) ]
  let claim = liftEffect (withdraw *> Signal.tryTake ready)
      cleanup :: forall a. (Socket -> Effect Unit) -> a -> Maybe Accepted -> Aff Unit
      cleanup end _ = liftEffect <<< traverse_ (end <<< _.socket)
  generalBracket claim
    { killed: cleanup destroy, failed: cleanup destroy, completed: cleanup finish } \picked -> case picked of
      Nothing -> pure false
      Just accepted -> handle accepted.incoming $> true
