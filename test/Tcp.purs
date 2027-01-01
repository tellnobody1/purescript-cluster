module Test.Cluster.Tcp (verify) where

import Prelude

import Cluster.Frame as Frame
import Cluster.Merkle as Merkle
import Cluster.Tcp as Tcp
import Cluster.Wire as Wire
import Control.Parallel (parOneOf)
import Control.Promise (Promise, toAffE)
import Data.Array as Array
import Data.Foldable (foldl, for_)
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
  let header msg = encode Wire.syncHeaderCodec msg >>= liftEffect <<< Frame.encode <<< Just
      batch changes = encode Wire.syncBatchCodec { changes } >>= liftEffect <<< Frame.encode <<< Just
      expand node = encode Wire.syncBranchesCodec { branches: [ { children: map Merkle.summary (Merkle.children node) } ] }
        >>= liftEffect <<< Frame.encode <<< Just
      a = { id: "a", host: "", port: 0, revision: 2.0, removed: true }
      b = { id: "b", host, port: 7946, revision: 1.0, removed: false }
      c = b { id = "c" }
      moved = b { port = 7947, revision = 2.0 }
      onlyA = Map.singleton a.id a
      onlyB = Map.singleton b.id b
      tree = Merkle.insert b (Merkle.insert a Merkle.empty)
      shared = Merkle.insert c Merkle.empty
      client = Merkle.insert c tree
      root = Merkle.summary client
      request = { clusterId: "test", sender: "client", recipient: "server", root }
      serverId = { clusterId: request.clusterId, nodeId: request.recipient }
      clientId = { clusterId: request.clusterId, nodeId: request.sender }
      response local = header (request { sender = "server", recipient = "client", root = Merkle.summary local })
  hello <- header request
  branches <- expand client
  let start = Bytes.concatAll [ hello, branches ]
  first <- batch [ a ]
  second <- batch [ b ]
  finish <- liftEffect (Frame.encode Nothing)
  local <- liftEffect (Ref.new shared)
  calls <- liftEffect (Ref.new [])
  let session = { local: serverId, current: Ref.read local }
      handle incoming = Ref.modify_ (_ <> [ incoming ]) calls
      expectBatches expected = do
        accepted <- liftEffect (Ref.read calls)
        unless (accepted == expected) $ throwError (error "Unexpected TCP request batches")
        liftEffect (Ref.write [] calls)
  bracket (Tcp.listen host 0 session handle) (liftEffect <<< Tcp.close) \server -> do
    port <- liftEffect (Tcp.port server)
    let reject frames sendFin expected = do
          answer <- liftEffect (Ref.read local) >>= response
          reply <- raw port [ Bytes.concatAll frames ] sendFin
          -- A reset can preempt the handshake. Rejected streams must
          -- never receive batches or a completion marker.
          unless (Bytes.length reply == 0 || reply == answer) $
            throwError (error "Invalid stream received an unexpected response")
          expectBatches expected
    -- C is shared, so A and B each have their own verifiable leaf range.
    -- Every valid batch survives an incomplete or invalid suffix.
    reject [ start, first, second ] true [ onlyA, onlyB ]
    reject [ start, first, Bytes.slice second 0 2 ] true [ onlyA ]
    reject [ start, first, Bytes.slice second 0 5 ] true [ onlyA ]
    reject [ start, first, Bytes.fromArray [ 0, 1, 0, 1 ] ] false [ onlyA ]
    reject [ start, first, first, finish ] false [ onlyA ]
    reject [ start, second, first, finish ] false []
    invalid <- batch [ a, b { port = 0 } ]
    reject [ start, invalid, second, finish ] false []
    -- Individually valid records must still reproduce the advertised root.
    wrongBatch <- batch [ a, moved ]
    reject [ start, wrongBatch, finish ] false []
    wrongLeaf <- batch [ moved ]
    reject [ start, first, wrongLeaf, finish ] false [ onlyA ]
    reject [ start, first, finish ] false [ onlyA ]
    reject [ finish ] false []
    for_ [ request { clusterId = "other" }, request { sender = "server" }, request { recipient = "other" }
         , request { root = root { digest = Bytes.fromArray [ 0 ] } }
         , request { root = root { count = -1 } }
         , request { root = root { revision = 1.0 } } ] \wrong -> do
      bad <- header wrong
      reply <- raw port [ Bytes.concatAll [ bad, first, finish ] ] false
      unless (Bytes.length reply == 0) $ throwError (error "Answered a malformed header")
      expectBatches []

    -- The first two writes split the header length and payload. The final
    -- write also contains two complete batches and the end marker.
    answer <- response shared
    let stream = Bytes.concatAll [ start, first, second, finish ]
    reply <- raw port
      [ Bytes.slice stream 0 1, Bytes.slice stream 1 6, Bytes.slice stream 6 (Bytes.length stream) ] false
    unless (reply == Bytes.concatAll [ answer, finish ]) $
      throwError (error "Failed to reassemble fragmented and coalesced frames")
    expectBatches [ onlyA, onlyB ]

    -- The forged expansion is structurally valid for another root.
    forged <- expand (Merkle.insert moved client)
    reject [ hello, forged, finish ] false []

    -- With no shared leaf the two rows form one range. Neither half
    -- can be applied independently of the advertised subtree digest.
    liftEffect (Ref.write Merkle.empty local)
    missing <- header (request { root = Merkle.summary tree })
    reject [ missing, first, second, finish ] false []

    let changed = Merkle.insert moved tree
    liftEffect (Ref.write changed local)

    let peer = { id: "server", host, port }
        exchange clientTree upload download = do
          received <- liftEffect (Ref.new [])
          Tcp.request peer { local: clientId, current: pure clientTree } \incoming ->
            Ref.modify_ (_ <> [ incoming ]) received
          expectBatches upload
          batches <- liftEffect (Ref.read received)
          unless (batches == download) $ throwError (error "Unexpected TCP response batches")
    let onlyMoved = Map.singleton moved.id moved
    exchange Merkle.empty [] [ Map.union onlyA onlyMoved ]
    exchange tree [] [ onlyMoved ]
    exchange (Merkle.insert a (Merkle.insert moved Merkle.empty)) [] []
    liftEffect (Ref.write tree local)
    exchange changed [ onlyMoved ] []

    -- Each terminal ID is present only on the client, one extension
    -- only on the server and a second extension on both. Interleaved
    -- comparisons must still yield just one batch per direction.
    let prefixes = map show (Array.range 100 199)
        common = map (\id -> b { id = id <> "-same" }) prefixes
        upload = map (\id -> a { id = id }) prefixes
        download = map (\id -> b { id = id <> "-extra" }) prefixes
        build = foldl (flip Merkle.insert) Merkle.empty
        table = foldl (\acc row -> Map.insert row.id row acc) Map.empty
    liftEffect (Ref.write (build (common <> download)) local)
    exchange (build (upload <> common)) [ table upload ] [ table download ]
