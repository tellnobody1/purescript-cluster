module Test.Cluster.Tcp (verify) where

import Prelude

import Cluster.Frame as Frame
import Cluster.Tcp as Tcp
import Cluster.Wire as Wire
import Control.Parallel (parOneOf)
import Control.Promise (Promise, toAffE)
import Data.Foldable (for_)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Effect (Effect)
import Effect.AVar as Signal
import Effect.Aff (Aff, Milliseconds(..), bracket, delay, error, throwError)
import Effect.Aff.AVar as AVar
import Effect.Class (liftEffect)
import Effect.Ref as Ref
import Effect.Uncurried (EffectFn2, mkEffectFn2)
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

foreign import data Socket :: Type
foreign import connect ::
  { hostname :: String, port :: Int
  , socket :: { "data" :: EffectFn2 Socket Uint8Array Unit, close :: Effect Unit, error :: Effect Unit }
  } -> Effect (Promise Socket)
foreign import write :: Socket -> Uint8Array -> Effect Int
foreign import end :: Socket -> Effect Unit
foreign import terminate :: Socket -> Effect Unit

host :: String
host = "127.0.0.1"

-- Write individual pieces on separate event loop turns. A FIN without
-- the zero-length frame signals an incomplete stream.
raw :: Int -> Array Uint8Array -> Boolean -> Aff Uint8Array
raw port chunks sendFin = do
  reply <- liftEffect (Ref.new (Bytes.fromArray []))
  closed <- AVar.empty
  let socket =
        { "data": mkEffectFn2 \_ bytes -> Ref.modify_ (\prev -> Bytes.concatAll [ prev, bytes ]) reply
        , close: void (Signal.tryPut unit closed)
        , error: pure unit
        }
  bracket (toAffE (connect { hostname: host, port, socket })) (liftEffect <<< terminate) \client -> do
    for_ chunks \chunk -> do
      sent <- liftEffect $ write client chunk
      unless (sent == Bytes.length chunk) $ throwError (error "Short test write")
      delay (Milliseconds 5.0)
    when sendFin (liftEffect (end client))
    done <- parOneOf [ AVar.read closed $> true, delay (Milliseconds 2000.0) $> false ]
    unless done $ throwError (error "TCP peer did not close after the stream")
    liftEffect $ Ref.read reply

verify :: Aff Unit
verify = do
  let request = { clusterId: "test", sender: "client", recipient: "server" }
      serverId = { clusterId: request.clusterId, nodeId: request.recipient }
      clientId = { clusterId: request.clusterId, nodeId: request.sender }
      header msg = encode Wire.syncHeaderCodec msg >>= liftEffect <<< Frame.encode <<< Just
      batch changes = encode Wire.syncBatchCodec { changes } >>= liftEffect <<< Frame.encode <<< Just
      a = { id: "a", host: "", port: 0, revision: 2.0, removed: true }
      b = { id: "b", host, port: 7946, revision: 1.0, removed: false }
      onlyA = Map.singleton a.id a
      onlyB = Map.singleton b.id b
      complete = Map.union onlyA onlyB
  start <- header request
  answer <- header (request { sender = "server", recipient = "client" })
  first <- batch [ a ]
  second <- batch [ b ]
  both <- batch [ a, b ]
  finish <- liftEffect (Frame.encode Nothing)
  table <- liftEffect (Ref.new Map.empty)
  calls <- liftEffect (Ref.new [])
  let handle incoming = do
        Ref.modify_ (_ <> [ incoming ]) calls
        Ref.modify_ (Map.union incoming) table
      expectBatches expected = do
        accepted <- liftEffect (Ref.read calls)
        unless (accepted == expected) $ throwError (error "Unexpected TCP request batches")
        liftEffect (Ref.write [] calls)
  bracket (Tcp.listen host 0 serverId (Ref.read table) handle) (liftEffect <<< Tcp.close) \server -> do
    port <- liftEffect (Tcp.port server)
    let reject frames sendFin expected = do
          reply <- raw port [ Bytes.concatAll frames ] sendFin
          unless (Bytes.length reply == 0) $ throwError (error "Invalid stream received a response")
          expectBatches expected
    -- Every valid batch survives an incomplete or invalid suffix. A bad
    -- record rejects its whole frame, including earlier records in it.
    reject [ start, first, second ] true [ onlyA, onlyB ]
    reject [ start, first, Bytes.slice second 0 2 ] true [ onlyA ]
    reject [ start, first, Bytes.slice second 0 5 ] true [ onlyA ]
    reject [ start, first, Bytes.fromArray [ 0, 1, 0, 1 ] ] false [ onlyA ]
    reject [ start, first, first, finish ] false [ onlyA ]
    reject [ start, second, first, finish ] false [ onlyB ]
    invalid <- batch [ b, b { id = "c", port = 0 } ]
    reject [ start, first, invalid, second, finish ] false [ onlyA ]
    reject [ finish ] false []
    for_ [ request { clusterId = "other" }, request { sender = "server" }, request { recipient = "other" } ] \wrong -> do
      bad <- header wrong
      reject [ bad, first, finish ] false []

    -- The first two writes split the header length and payload. The final
    -- write also contains two complete batches and the end marker.
    liftEffect (Ref.write Map.empty table)
    let stream = Bytes.concatAll [ start, first, second, finish ]
    reply <- raw port
      [ Bytes.slice stream 0 1, Bytes.slice stream 1 6, Bytes.slice stream 6 (Bytes.length stream) ] false
    unless (reply == Bytes.concatAll [ answer, both, finish ]) $
      throwError (error "Failed to reassemble fragmented and coalesced frames")
    expectBatches [ onlyA, onlyB ]

    let peer = { id: "server", host, port }
    for_ [ Map.empty, complete ] \local -> do
      received <- liftEffect (Ref.new [])
      Tcp.request peer clientId local \incoming -> Ref.modify_ (_ <> [ incoming ]) received
      expectBatches (if Map.isEmpty local then [] else [ complete ])
      batches <- liftEffect (Ref.read received)
      unless (batches == [ complete ]) $ throwError (error "Missing TCP response batch")
