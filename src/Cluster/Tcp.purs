module Cluster.Tcp (Listener, listen, port, close, request, maxFrame) where

import Prelude

import Data.Either (Either(..), fromRight)
import Data.Foldable (for_)
import Data.Maybe (Maybe(..))
import Data.Nullable (Nullable, toMaybe)
import Effect (Effect)
import Effect.Aff (Aff, bracket, effectCanceler, makeAff)
import Effect.Class (liftEffect)
import Effect.Exception (Error, catchException, error, throw)
import Effect.Ref as Ref
import Effect.Uncurried (EffectFn1, EffectFn2, mkEffectFn1, mkEffectFn2)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

maxFrame :: Int
maxFrame = 4 * 1024 * 1024

deadlineMs :: Int
deadlineMs = 3000

checkSize :: Int -> Effect Unit
checkSize n = unless (between 1 maxFrame n) (throw "Invalid cluster frame size")

frame :: Uint8Array -> Effect Uint8Array
frame payload = do
  let n = Bytes.length payload
  checkSize n
  pure $ Bytes.concatAll
    [ Bytes.fromArray [ 0, n / 65536, (n / 256) `mod` 256, n `mod` 256 ], payload ]

foreign import data Buffer :: Type
foreign import allocate :: Int -> Effect Buffer
foreign import copy :: Buffer -> Uint8Array -> Int -> Effect Unit
foreign import freeze :: Buffer -> Effect Uint8Array

data Stage = Header Uint8Array | Body Buffer Int Int | Done

-- TCP may split even the four-byte header. Allocate once after checking it,
-- then fill the payload in place, exposing it only when complete.
reader :: (Uint8Array -> Effect Unit) -> Effect (Uint8Array -> Effect Unit)
reader deliver = do
  stage <- Ref.new (Header (Bytes.fromArray []))
  let
    fill buffer size offset chunk = do
      let next = offset + Bytes.length chunk
      when (next > size) (throw "Trailing bytes after cluster frame")
      copy buffer chunk offset
      if next < size then Ref.write (Body buffer size next) stage
      else do
        Ref.write Done stage
        freeze buffer >>= deliver
  pure \chunk -> Ref.read stage >>= case _ of
    Done -> throw "Unexpected second cluster frame"
    Body buffer size offset -> fill buffer size offset chunk
    Header prefix -> do
      let n = 4 - Bytes.length prefix
          header = Bytes.concatAll [ prefix, Bytes.slice chunk 0 n ]
          byte i = fromRight 255 (Bytes.index header i)
      if Bytes.length header < 4 then Ref.write (Header header) stage
      else do
        let size = if byte 0 == 0 then byte 1 * 65536 + byte 2 * 256 + byte 3 else 0
        checkSize size
        buffer <- allocate size
        fill buffer size 0 (Bytes.slice chunk n (Bytes.length chunk))

foreign import data Timer :: Type
foreign import after :: Int -> Effect Unit -> Effect Timer
foreign import cancel :: Timer -> Effect Unit

foreign import data Listener :: Type
foreign import data Socket :: Type
type Session = { receive :: Uint8Array -> Effect Unit, timer :: Timer }
foreign import bindTcp ::
  { hostname :: String, port :: Int
  , socket ::
      { open :: EffectFn1 Socket Unit, close :: EffectFn1 Socket Unit
      , data :: EffectFn2 Socket Uint8Array Unit, error :: EffectFn1 Socket Unit
      }
  } -> Effect Listener
foreign import port :: Listener -> Effect Int
foreign import close :: Listener -> Effect Unit
foreign import attach :: Socket -> Session -> Effect Unit
foreign import session :: Socket -> Effect (Nullable Session)
foreign import terminate :: Socket -> Effect Unit
foreign import finish :: Socket -> Uint8Array -> Effect Int

listen :: String -> Int -> (Uint8Array -> Effect (Maybe Uint8Array)) -> Aff Listener
listen hostname number handle = liftEffect do
  active <- Ref.new 0
  let
    open socket = do
      count <- Ref.modify (_ + 1) active
      if count > 16 then terminate socket
      else do
        timer <- after deadlineMs (terminate socket)
        receive <- reader \payload -> handle payload >>= case _ of
          Nothing -> terminate socket
          Just response -> do
            -- Bun's end(data) queues the unwritten suffix until drain.
            sent <- frame response >>= finish socket
            when (sent < 0) (terminate socket)
        attach socket { receive, timer }
    receiveChunk socket chunk = catchException (\_ -> terminate socket) do
      context <- toMaybe <$> session socket
      for_ context \s -> s.receive chunk
    closed socket = do
      Ref.modify_ (_ - 1) active
      context <- toMaybe <$> session socket
      for_ context \s -> cancel s.timer
  bindTcp
    { hostname, port: number
    , socket:
        { open: mkEffectFn1 open, close: mkEffectFn1 closed
        , data: mkEffectFn2 receiveChunk, error: mkEffectFn1 terminate
        }
    }

-- Bun's node:net socket is available before connection establishment,
-- so cancellation and the absolute deadline also cover a pending connect.
foreign import data Client :: Type
foreign import newClient :: Effect Client
foreign import onError :: Client -> EffectFn1 Error Unit -> Effect Unit
foreign import onClose :: Client -> Effect Unit -> Effect Unit
foreign import onData :: Client -> EffectFn1 Uint8Array Unit -> Effect Unit
foreign import connect :: Client -> String -> Int -> Effect Unit -> Effect Unit
foreign import write :: Client -> Uint8Array -> Effect Unit
foreign import destroy :: Client -> Effect Unit

request :: String -> Int -> Uint8Array -> Aff Uint8Array
request host number body = do
  bytes <- liftEffect (frame body)
  bracket (liftEffect newClient) (liftEffect <<< destroy) \client -> makeAff \done -> do
    timer <- after deadlineMs (done (Left (error "Cluster sync timed out")))
    let complete result = cancel timer *> done result
        failed = complete <<< Left
    receive <- reader (complete <<< Right)
    onError client (mkEffectFn1 failed)
    onClose client (failed (error "Incomplete cluster response"))
    onData client (mkEffectFn1 (catchException failed <<< receive))
    catchException failed $ connect client host number (catchException failed (write client bytes))
    pure (effectCanceler (cancel timer))
