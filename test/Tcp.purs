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
      level node = { children: map Merkle.summary (Merkle.children node) }
      group nodes extra = { branches: map level nodes, speculative: map level extra }
      expand nodes extra = encode Wire.syncBranchesCodec (group nodes extra) >>= liftEffect <<< Frame.encode <<< Just
      a = { id: "a", host: "", port: 0, revision: 2.0, removed: true }
      b = { id: "b", host, port: 7946, revision: 1.0, removed: false }
      c = b { id = "c" }
      moved = b { port = 7947, revision = 2.0 }
      onlyA = Map.singleton a.id a
      onlyB = Map.singleton b.id b
      tree = Merkle.insert b (Merkle.insert a Merkle.empty)
      shared = Merkle.insert c Merkle.empty
      client = Merkle.insert c tree
      describe node =
        { clusterId: "test", sender: "client", recipient: "server"
        , root: Merkle.summary node, firstLevel: level node, expansion: group [] []
        }
      request = describe client
      root = request.root
      children = request.firstLevel.children
      serverId = { clusterId: request.clusterId, nodeId: request.recipient }
      clientId = { clusterId: request.clusterId, nodeId: request.sender }
      response node nodes extra = header ((describe node)
        { sender = "server", recipient = "client", expansion = group nodes extra })
  start <- header request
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
    let rejectAfter answer frames sendFin expected = do
          reply <- raw port [ Bytes.concatAll frames ] sendFin
          -- A reset can preempt the handshake. Rejected streams must
          -- never receive batches or a completion marker.
          unless (Bytes.length reply == 0 || reply == answer) $
            throwError (error "Invalid stream received an unexpected response")
          expectBatches expected
        reject frames sendFin expected = do
          node <- liftEffect (Ref.read local)
          answer <- response node [] []
          rejectAfter answer frames sendFin expected
        rejectHeader wrong = do
          bad <- header wrong
          reply <- raw port [ Bytes.concatAll [ bad, first, finish ] ] false
          unless (Bytes.length reply == 0) $ throwError (error "Answered a malformed header")
          expectBatches []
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
    movedBatch <- batch [ moved ]
    reject [ start, first, movedBatch, finish ] false [ onlyA ]
    reject [ start, first, finish ] false [ onlyA ]
    reject [ finish ] false []
    for_ [ request { clusterId = "other" }, request { sender = "server" }, request { recipient = "other" }
         , request { root = root { digest = Bytes.fromArray [ 0 ] } }
         , request { root = root { count = -1 } }
         , request { root = root { revision = 1.0 } }
         , request { firstLevel = { children: [] } }
         , request { firstLevel = { children: Array.drop 1 children } }
         , request { firstLevel = { children: Array.reverse children } }
         , request { expansion = group [ tree ] [] }
         , request { expansion = group [] [ tree ] }
         , request { root = Merkle.summary shared }
         , request { root = Merkle.summary Merkle.empty }
         ] rejectHeader

    -- The first two writes split the header length and payload. The final
    -- write also contains two complete batches and the end marker.
    answer <- response shared [] []
    let stream = Bytes.concatAll [ start, first, second, finish ]
    reply <- raw port
      [ Bytes.slice stream 0 1, Bytes.slice stream 1 6, Bytes.slice stream 6 (Bytes.length stream) ] false
    unless (reply == Bytes.concatAll [ answer, finish ]) $
      throwError (error "Failed to reassemble fragmented and coalesced frames")
    expectBatches [ onlyA, onlyB ]

    -- A matching root cannot excuse a forged first level.
    liftEffect (Ref.write client local)
    rejectHeader (request { firstLevel = level (Merkle.insert moved client) })

    -- Both roots branch. The client sends C and the server sends moved B
    -- immediately after their headers, without a separate branch exchange.
    let changed = Merkle.insert moved tree
    liftEffect (Ref.write changed local)
    third <- batch [ c ]
    changedHeader <- response changed [] []
    direct <- raw port [ Bytes.concatAll [ start, third, finish ] ] false
    unless (direct == Bytes.concatAll [ changedHeader, movedBatch, finish ]) $
      throwError (error "Expected a record batch directly after the TCP header")
    expectBatches [ Map.singleton c.id c ]

    -- The server includes B's children in its header. Receiving the
    -- client's branch should lead straight to the winning record.
    let child = b { id = "b2" }
        oldB = Merkle.insert child (Merkle.insert b Merkle.empty)
        newB = Merkle.insert moved oldB
        nested = Merkle.insert a newB
    liftEffect (Ref.write nested local)
    nestedStart <- header (describe (Merkle.insert a oldB))
    nestedAnswer <- response nested [ newB ] []
    oldBranch <- expand [ oldB ] []
    newBranch <- expand [ newB ] []
    extra <- expand [ oldB, oldB ] []
    missingBranches <- expand [] [ oldB ]
    unsolicited <- expand [ oldB ] [ oldB ]
    for_ [ newBranch, extra, missingBranches, unsolicited ] \bad ->
      rejectAfter nestedAnswer [ nestedStart, bad, finish ] false []
    deep <- raw port [ Bytes.concatAll [ nestedStart, oldBranch, finish ] ] false
    unless (deep == Bytes.concatAll [ nestedAnswer, movedBatch, finish ]) $
      throwError (error "Expected the deeper branch in the TCP header")
    expectBatches []

    -- The client's root is B, while the server has B one level down.
    -- Only the server should expand B, even after aligning the prefixes.
    narrow <- header (describe oldB)
    both <- batch [ a, moved ]
    wider <- raw port [ Bytes.concatAll [ narrow, finish ] ] false
    unless (wider == Bytes.concatAll [ nestedAnswer, both, finish ]) $
      throwError (error "Did not reuse the client's first level after aligning prefixes")
    expectBatches []

    liftEffect (Ref.write oldB local)
    wide <- header (describe nested)
    narrowAnswer <- response oldB [] []
    narrower <- raw port [ Bytes.concatAll [ wide, newBranch, both, finish ] ] false
    unless (narrower == Bytes.concatAll [ narrowAnswer, finish ]) $
      throwError (error "Repeated the server's first level after aligning prefixes")
    expectBatches [ Map.insert moved.id moved onlyA ]

    -- The next difference is under B2. The server speculates one level
    -- beyond B so the client can answer both comparisons in one frame.
    let grandchild = b { id = "b21" }
        movedChild = moved { id = "b2" }
        oldB2 = Merkle.insert grandchild (Merkle.insert child Merkle.empty)
        newB2 = Merkle.insert movedChild oldB2
        oldParent = Merkle.insert b oldB2
        newParent = Merkle.insert b newB2
        deeper = Merkle.insert a newParent
    liftEffect (Ref.write deeper local)
    deeperStart <- header (describe (Merkle.insert a oldParent))
    deeperAnswer <- response deeper [ newParent ] [ newB2 ]
    incomplete <- expand [ oldParent ] []
    forged <- expand [ oldParent, newB2 ] []
    duplicate <- expand [ oldParent, oldB2, oldB2 ] []
    for_ [ incomplete, forged, duplicate ] \bad ->
      rejectAfter deeperAnswer [ deeperStart, bad, finish ] false []
    paired <- expand [ oldParent, oldB2 ] []
    lastBatch <- batch [ movedChild ]
    pipelined <- raw port [ Bytes.concatAll [ deeperStart, paired, finish ] ] false
    unless (pipelined == Bytes.concatAll [ deeperAnswer, lastBatch, finish ]) $
      throwError (error "Expected speculative B2 in the response header")
    expectBatches []

    -- A speculative level must cover every internal sibling in order,
    -- even when the receiver can already prune a matching subtree.
    let other = b { id = "a2" }
        sibling = Merkle.insert other (Merkle.insert a Merkle.empty)
        wrongSibling = Merkle.insert (other { port = 7949 }) sibling
        wideTree parent = Merkle.insert other (Merkle.insert a parent)
        preview nodes = (describe (wideTree oldParent)) { expansion = group [] nodes }
    liftEffect (Ref.write (wideTree newParent) local)
    for_ [ [ sibling ], [ oldParent, sibling ], [ wrongSibling, oldParent ], [ sibling, oldParent, newB2 ]
         , [ sibling, oldParent, oldB2, oldB2 ] ] (rejectHeader <<< preview)
    -- Two extra levels in the request let the responder answer both B and
    -- B2 in its header. The matching A subtree should never be sent back.
    speculative <- header (preview [ sibling, oldParent, oldB2 ])
    combined <- response (wideTree newParent) [ newParent, newB2 ] []
    repaired <- raw port [ Bytes.concatAll [ speculative, finish ] ] false
    unless (repaired == Bytes.concatAll [ combined, lastBatch, finish ]) $
      throwError (error "Expected only differing branches from both speculative levels")
    expectBatches []

    -- With no shared leaf the two rows form one range. Neither half
    -- can be applied independently of the advertised subtree digest.
    liftEffect (Ref.write Merkle.empty local)
    missing <- header (describe tree)
    reject [ missing, first, second, finish ] false []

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
    liftEffect (Ref.write deeper local)
    exchange (Merkle.insert a oldParent) [] [ Map.singleton movedChild.id movedChild ]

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
