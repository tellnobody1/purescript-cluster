module Test.Cluster.Tcp (verify) where

import Prelude

import Cluster.Frame as Frame
import Cluster.Sync as Sync
import Cluster.Tcp as Tcp
import Cluster.Wire as Wire
import Control.Parallel (parOneOf)
import Control.Promise (Promise, toAffE)
import Data.Array as Array
import Data.Foldable (for_)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Data.Nullable (notNull, null)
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
  let generation n = "00000000-0000-4000-8000-00000000000" <> show n
      watermark = { generation: generation 1, sequence: 2.0 }
      request = { clusterId: "test", sender: "client", recipient: "server", watermark, received: null }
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
  answer <- header (request { sender = "server", recipient = "client"
    , watermark = { generation: generation 2, sequence: 0.0 } })
  first <- batch [ a ]
  second <- batch [ b ]
  finish <- liftEffect (Frame.encode Nothing)
  table <- liftEffect (Ref.new Map.empty)
  session <- liftEffect $ Sync.session serverId (Sync.initial (generation 2) <$> Ref.read table)
  calls <- liftEffect (Ref.new [])
  let handle _ incoming = do
        Ref.modify_ (_ <> [ incoming ]) calls
        Ref.modify_ (Map.union incoming) table
      expectBatches expected = do
        accepted <- liftEffect (Ref.read calls)
        unless (accepted == expected) $ throwError (error "Unexpected TCP request batches")
        liftEffect (Ref.write [] calls)
  bracket (Tcp.listen host 0 session handle) (liftEffect <<< Tcp.close) \server -> do
    port <- liftEffect (Tcp.port server)
    let reject frames sendFin expected = do
          reply <- raw port [ Bytes.concatAll frames ] sendFin
          -- A reset can preempt the handshake. A rejected stream must
          -- never receive batches, an end marker or an advanced cursor.
          unless (Bytes.length reply == 0 || (Array.head frames == Just start && reply == answer)) $
            throwError (error "Invalid stream received an unexpected response")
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
    for_ [ request { clusterId = "other" }, request { sender = "server" }, request { recipient = "other" }
         , request { watermark = watermark { generation = "" } }
         , request { watermark = watermark { sequence = -1.0 } }
         , request { received = notNull (watermark { sequence = -1.0 }) } ] \wrong -> do
      bad <- header wrong
      reject [ bad, first, finish ] false []

    -- The first two writes split the header length and payload. The final
    -- write also contains two complete batches and the end marker. The
    -- reply uses the table captured when the headers were exchanged.
    liftEffect (Ref.write onlyB table)
    let stream = Bytes.concatAll [ start, first, second, finish ]
    reply <- raw port
      [ Bytes.slice stream 0 1, Bytes.slice stream 1 6, Bytes.slice stream 6 (Bytes.length stream) ] false
    unless (reply == Bytes.concatAll [ answer, second, finish ]) $
      throwError (error "Failed to reassemble fragmented and coalesced frames")
    expectBatches [ onlyA, onlyB ]

    let peer = { id: "server", host, port }
        client n local = liftEffect $ Sync.session clientId (pure (Sync.initial (generation n) local))
        exchange local upload download = do
          received <- liftEffect (Ref.new [])
          Tcp.request peer local \_ incoming -> Ref.modify_ (_ <> [ incoming ]) received
          expectBatches upload
          batches <- liftEffect (Ref.read received)
          unless (batches == download) $ throwError (error "Unexpected TCP response batches")
    empty <- client 3 Map.empty
    exchange empty [] [ complete ]
    -- A completed sequence zero is distinct from having no cursor.
    firstClient <- client 4 complete
    exchange firstClient [ complete ] [ complete ]
    exchange firstClient [] []
    restarted <- client 5 complete
    exchange restarted [ complete ] [ complete ]
