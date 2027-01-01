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
import Data.Nullable (notNull)
import Effect (Effect)
import Effect.AVar as Signal
import Effect.Aff (Aff, Milliseconds(..), bracket, delay, error, throwError)
import Effect.Aff.AVar as AVar
import Effect.Class (liftEffect)
import Effect.Exception (throw)
import Effect.Ref as Ref
import Effect.Uncurried (EffectFn2, mkEffectFn2)
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes
import Test.Cluster.Index (indexTree)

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

data FollowUp = WaitForClose | DisconnectAfter (Aff Unit) | Acknowledge Uint8Array Uint8Array

-- Split writes across event loop turns. Only acknowledge a complete reply,
-- even when the network splits it across several reads.
raw :: Int -> Array Uint8Array -> FollowUp -> Aff Uint8Array
raw port chunks followUp = do
  reply <- liftEffect (Ref.new (Bytes.fromArray []))
  closed <- AVar.empty
  let socket =
        { "data": mkEffectFn2 \client bytes -> do
            received <- Ref.modify (\prev -> Bytes.concatAll [ prev, bytes ]) reply
            case followUp of
              Acknowledge expected ack | received == expected -> void (write client ack)
              _ -> pure unit
        , close: void (Signal.tryPut unit closed)
        , error: pure unit
        }
  bracket (toAffE (connect { hostname: host, port, socket })) (liftEffect <<< terminate) \client -> do
    for_ chunks \chunk -> do
      sent <- liftEffect $ write client chunk
      unless (sent == Bytes.length chunk) $ throwError (error "Short test write")
      delay (Milliseconds 5.0)
    let wait = do
          case followUp of
            DisconnectAfter saved -> saved *> liftEffect (end client)
            _ -> pure unit
          AVar.read closed
    done <- parOneOf [ wait $> true, delay (Milliseconds 2000.0) $> false ]
    unless done $ throwError (error "TCP peer did not close after the stream")
    liftEffect $ Ref.read reply

verify :: Aff Unit
verify = do
  let frame msg = encode Wire.syncFrameCodec msg >>= liftEffect <<< Frame.encode
      empty = Wire.emptyFrame
      initial info = empty { header = notNull info }
      header = frame <<< initial
      batch changes finished = frame (empty { changes = changes, finished = finished })
      inline nodes leaves = { children: map Merkle.summary nodes, leaves }
      level node = inline (Merkle.children node) []
      group nodes extra = { branches: map level nodes, speculative: map level extra }
      expand nodes extra = frame (empty { expansion = group nodes extra })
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
        , root: Merkle.summary node, firstLevel: level node, ticket: ""
        }
      request = describe client
      root = request.root
      children = request.firstLevel.children
      serverId = { clusterId: request.clusterId, nodeId: request.recipient }
      clientId = { clusterId: request.clusterId, nodeId: request.sender }
      respond node expansion changes finished =
        let info = (describe node) { sender = "server", recipient = "client" }
        in frame ((initial info) { expansion = expansion, changes = changes, finished = finished })
      response node nodes extra = respond node (group nodes extra)
  start <- header request
  first <- batch [ a ] false
  second <- batch [ b ] true
  ack <- frame (empty { finished = true })
  local <- liftEffect (Ref.new shared)
  calls <- liftEffect (Ref.new [])
  failSave <- liftEffect (Ref.new false)
  applied <- AVar.empty
  let session = { local: serverId, current: indexTree <$> Ref.read local }
      handle incoming = do
        Ref.modify_ (_ <> [ incoming ]) calls
        failed <- Ref.read failSave
        when failed (throw "Storage unavailable")
        void (Signal.tryPut unit applied)
      expectBatches expected = do
        accepted <- liftEffect (Ref.read calls)
        unless (accepted == expected) $ throwError (error "Unexpected TCP request batches")
        void (AVar.tryTake applied)
        liftEffect (Ref.write [] calls)
  bracket (Tcp.listen host 0 session handle) (liftEffect <<< Tcp.close) \server -> do
    port <- liftEffect (Tcp.port server)
    let acknowledge requests expected = raw port [ Bytes.concatAll requests ] (Acknowledge expected ack)
        rejectAfter answer frames sendFin expected = do
          -- Race the disconnect against the remaining exchange only once
          -- the first batch is durable, even on a cold runtime.
          let followUp = if sendFin then DisconnectAfter (AVar.take applied) else WaitForClose
          reply <- raw port [ Bytes.concatAll frames ] followUp
          -- A reset can preempt the handshake. Never acknowledge a
          -- rejected batch or respond to an invalid comparison.
          unless (Bytes.length reply == 0 || reply == answer) $
            throwError (error "Invalid stream received an unexpected response")
          expectBatches expected
        reject frames sendFin expected = do
          node <- liftEffect (Ref.read local)
          answer <- response node [] [] [] false
          rejectAfter answer frames sendFin expected
        rejectHeader wrong = do
          bad <- frame wrong
          reply <- raw port [ bad ] WaitForClose
          unless (Bytes.length reply == 0) $ throwError (error "Answered a malformed header")
          expectBatches []
    -- C is shared, so A and B each have their own verifiable leaf range.
    -- Every valid batch survives an incomplete or invalid suffix.
    reject [ start, first ] true [ onlyA ]
    reject [ start, first, Bytes.slice second 0 2 ] true [ onlyA ]
    reject [ start, first, Bytes.slice second 0 5 ] true [ onlyA ]
    reject [ start, first, Bytes.fromArray [ 0, 1, 0, 1 ] ] false [ onlyA ]
    reject [ start, first, Bytes.fromArray [ 0, 0, 0, 0 ] ] false [ onlyA ]
    reject [ start, first, first, second ] false [ onlyA ]
    reject [ start, second, first ] false []
    invalid <- batch [ a, b { port = 0 } ] true
    reject [ start, invalid ] false []
    -- Individually valid records must still reproduce the advertised root.
    wrongBatch <- batch [ a, moved ] true
    reject [ start, wrongBatch ] false []
    movedBatch <- batch [ moved ] true
    reject [ start, first, movedBatch ] false [ onlyA ]
    -- Validate completion against the remaining work before persisting
    -- any record in that frame, even when every record verifies.
    early <- batch [ a ] true
    unfinished <- batch [ b ] false
    stalled <- frame empty
    reject [ start, early ] false []
    reject [ start, first, unfinished ] false [ onlyA ]
    reject [ start, first, ack ] false [ onlyA ]
    reject [ start, first, second, ack ] false [ onlyA ]
    reject [ start, first, stalled ] false [ onlyA ]
    reject [ start, first, start ] false [ onlyA ]
    reject [ ack ] false []
    for_ [ request { clusterId = "other" }, request { sender = "server" }, request { recipient = "other" }
         , request { root = root { digest = Bytes.fromArray [ 0 ] } }
         , request { root = root { count = -1 } }
         , request { root = root { revision = 1.0 } }
         , request { firstLevel = { children: [], leaves: [] } }
         , request { firstLevel = { children: Array.drop 1 children, leaves: [] } }
         , request { firstLevel = { children: Array.reverse children, leaves: [] } }
         , request { root = Merkle.summary shared }
         , request { root = Merkle.summary Merkle.empty }
         ] (rejectHeader <<< initial)
    let opening = initial request
    for_ [ opening { expansion = group [ tree ] [] }
         , opening { expansion = group [] [ tree ] }
         , opening { changes = [ a ] }
         , opening { target = 1 }
         , opening { finished = true }
         ] rejectHeader

    -- The parent digest authenticates every inline record. Reject a
    -- malformed or reordered list before applying any valid prefix.
    let candidates leaves = initial (request { firstLevel = inline [] leaves })
        hint n = Bytes.fromArray ([ n ] <> Array.replicate (2 * n) 0)
    rejectHeader ((candidates [ a, b, c ]) { hints = hint 2 })
    -- Reconciliation is a reply, even if the opening records are valid.
    rejectHeader ((candidates [ a, b, c ]) { reconciled = true })
    for_ [ [ a, moved, c ], [ a, b { port = 0 }, c ], [ a, b, b, c ]
         , [ b, a, c ], [ a, c ] ] (rejectHeader <<< candidates)
    rejectHeader (initial (request { firstLevel = inline [ shared ] [ a, b, c ] }))
    inlineStart <- frame (candidates [ a, b, c ])
    inlineAnswer <- response shared [] [] [] true
    accepted <- raw port [ inlineStart ] WaitForClose
    unless (accepted == inlineAnswer) $ throwError (error "Expected the header to acknowledge inline records")
    expectBatches [ Map.union onlyA onlyB ]

    -- The first two writes split the header length and payload. The final
    -- write also contains two batches, the second marked as final.
    answer <- response shared [] [] [] false
    let joined = Bytes.concatAll [ start, first, second ]
    reply <- raw port
      [ Bytes.slice joined 0 1, Bytes.slice joined 1 6, Bytes.slice joined 6 (Bytes.length joined) ] WaitForClose
    unless (reply == Bytes.concatAll [ answer, ack ]) $
      throwError (error "Failed to reassemble fragmented and coalesced frames")
    expectBatches [ onlyA, onlyB ]

    -- A matching root cannot excuse a forged first level.
    liftEffect (Ref.write client local)
    rejectHeader (initial (request { firstLevel = level (Merkle.insert moved client) }))
    same <- response client [] [] [] true
    equal <- raw port [ start ] WaitForClose
    unless (equal == same) $ throwError (error "Matching views did not finish in two headers")
    expectBatches []

    -- Both roots branch. The server piggybacks moved B on its header,
    -- then acknowledges C only after accepting the client's final batch.
    let changed = Merkle.insert moved tree
    liftEffect (Ref.write changed local)
    third <- batch [ c ] true
    changedHeader <- response changed [] [] [ moved ] false
    direct <- raw port [ start ] (Acknowledge changedHeader third)
    unless (direct == Bytes.concatAll [ changedHeader, ack ]) $
      throwError (error "Expected a record in the TCP header and an acknowledgment")
    expectBatches [ Map.singleton c.id c ]

    -- The server is waiting for the client's branch, so it sends B's
    -- records in its proof. The client's final proof acknowledges them.
    let child = b { id = "b2" }
        oldB = Merkle.insert child (Merkle.insert b Merkle.empty)
        newB = Merkle.insert moved oldB
        nested = Merkle.insert a newB
    liftEffect (Ref.write nested local)
    nestedStart <- header (describe (Merkle.insert a oldB))
    nestedAnswer <- respond nested { branches: [ inline [] [ moved, child ] ], speculative: [] } [] false
    oldBranch <- frame (empty { expansion = group [ oldB ] [], finished = true })
    newBranch <- expand [ newB ] []
    extra <- expand [ oldB, oldB ] []
    missingBranches <- expand [] [ oldB ]
    unsolicited <- expand [ oldB ] [ oldB ]
    rejectAfter (Bytes.fromArray []) [ nestedStart, oldBranch ] false []
    for_ [ newBranch, extra, missingBranches, unsolicited ] \bad -> do
      badReply <- raw port [ nestedStart ] (Acknowledge nestedAnswer bad)
      unless (badReply == nestedAnswer) $ throwError (error "Answered malformed branch proof")
      expectBatches []
    deep <- raw port [ nestedStart ] (Acknowledge nestedAnswer oldBranch)
    unless (deep == nestedAnswer) $
      throwError (error "Repeated an acknowledged inline record")
    expectBatches []

    -- Reverse the direction. A winning inline record must be saved
    -- before the server can mark its comparison complete.
    liftEffect (Ref.write (Merkle.insert a oldB) local)
    let proposed = (initial (describe nested))
          { expansion = { branches: [], speculative: [ inline [] [ moved, child ] ] } }
        onlyMoved = Map.singleton moved.id moved
    offer <- frame proposed
    liftEffect (Ref.write true failSave)
    refused <- raw port [ offer ] WaitForClose
    unless (Bytes.length refused == 0) $ throwError (error "Acknowledged a failed inline write")
    expectBatches [ onlyMoved ]
    liftEffect (Ref.write false failSave)
    confirmed <- raw port [ offer ] WaitForClose
    proof <- response (Merkle.insert a oldB) [ oldB ] [] [] true
    unless (confirmed == proof) $ throwError (error "Expected the final proof to acknowledge the inline write")
    expectBatches [ onlyMoved ]
    liftEffect (Ref.write nested local)

    -- The client's root is B, while the server has B one level down.
    -- Only the server should expand B, even after aligning the prefixes.
    narrow <- header (describe oldB)
    wideAnswer <- response nested [ newB ] [] [ a, moved ] true
    -- An acknowledgment sent with the request predates the final record.
    rejectAfter (Bytes.fromArray []) [ narrow, ack ] false []
    wider <- acknowledge [ narrow ] wideAnswer
    unless (wider == wideAnswer) $
      throwError (error "Did not reuse the client's first level after aligning prefixes")
    expectBatches []

    liftEffect (Ref.write oldB local)
    wide <- header (describe nested)
    narrowAnswer <- response oldB [] [] [] false
    -- A proof, its records and completion form one validation unit.
    let final = empty { expansion = group [ newB ] [], changes = [ a, moved ], finished = true }
    for_ [ final { expansion = group [ oldB ] [] }
         , final { changes = [ a, b ] }
         , final { changes = [ a ] }
         , final { finished = false }
         , final { header = notNull request }
         , final { hints = hint 2 }
         , final { target = 1 }
         , final { buckets = Bytes.newUint8Array (Wire.bucketCount * Wire.bucketWidth) }
         , final { reconciled = true }
         ] \bad -> do
      malformed <- frame bad
      rejectAfter narrowAnswer [ wide, malformed ] false []
    combinedBatch <- frame final
    narrower <- raw port [ Bytes.concatAll [ wide, combinedBatch ] ] WaitForClose
    unless (narrower == Bytes.concatAll [ narrowAnswer, ack ]) $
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
    deeperAnswer <- respond deeper
      { branches: [ inline [ newB2 ] [ b ] ], speculative: [ inline [] [ movedChild, grandchild ] ] } [] false
    incomplete <- expand [ oldParent ] []
    forged <- expand [ oldParent, newB2 ] []
    duplicate <- expand [ oldParent, oldB2, oldB2 ] []
    for_ [ incomplete, forged, duplicate ] \bad -> do
      badReply <- raw port [ deeperStart ] (Acknowledge deeperAnswer (Bytes.concatAll [ bad, ack ]))
      unless (badReply == deeperAnswer) $ throwError (error "Answered malformed speculative proof")
      expectBatches []
    paired <- frame (empty { expansion = group [ oldParent, oldB2 ] [], finished = true })
    pipelined <- raw port [ deeperStart ] (Acknowledge deeperAnswer paired)
    unless (pipelined == deeperAnswer) $
      throwError (error "Expected speculative B2 in the response header")
    expectBatches []

    -- A speculative level must cover every internal sibling in order,
    -- even when the receiver can already prune a matching subtree.
    let other = b { id = "a2" }
        sibling = Merkle.insert other (Merkle.insert a Merkle.empty)
        wrongSibling = Merkle.insert (other { port = 7949 }) sibling
        wideTree parent = Merkle.insert other (Merkle.insert a parent)
        preview nodes = (initial (describe (wideTree oldParent))) { expansion = group [] nodes }
    liftEffect (Ref.write (wideTree newParent) local)
    for_ [ [ sibling ], [ oldParent, sibling ], [ wrongSibling, oldParent ], [ sibling, oldParent, newB2 ]
         , [ sibling, oldParent, oldB2, oldB2 ] ] (rejectHeader <<< preview)
    -- The two unexpanded parents need exactly two complete hint groups.
    -- A group cannot have fewer than two children or exceed its parent count.
    let hintsForBoth = Bytes.concatAll [ hint 2, hint 2 ]
    for_ [ hint 2, Bytes.concatAll [ hint 1, hint 2 ], Bytes.concatAll [ hint 3, hint 2 ]
         , Bytes.slice hintsForBoth 0 (Bytes.length hintsForBoth - 1), Bytes.concatAll [ hintsForBoth, hint 2 ]
         ] \hints -> rejectHeader ((preview []) { hints = hints })
    -- After disclosing both parents, only B2 remains. Even valid hint
    -- lengths cannot excuse a B proof from a different membership view.
    rejectHeader ((preview [ sibling, newParent ]) { hints = hint 2 })
    let matching leaves = (preview [])
          { expansion = { branches: [], speculative: [ inline [] leaves, level oldParent ] } }
    for_ [ [ a, other { port = 7949 } ], [ other, a ], [ a, other, other ] ] (rejectHeader <<< matching)
    -- Both B and B2 proofs, the winning row and completion fit in the
    -- response header. The matching A subtree should never be sent back.
    speculative <- frame (preview [ sibling, oldParent, oldB2 ])
    combined <- response (wideTree newParent) [ newParent, newB2 ] [] [ movedChild ] true
    repaired <- acknowledge [ speculative ] combined
    unless (repaired == combined) $
      throwError (error "Expected only differing branches from both speculative levels")
    expectBatches []

    -- With no shared leaf the two rows form one range. Neither half
    -- can be applied independently of the advertised subtree digest.
    liftEffect (Ref.write Merkle.empty local)
    missing <- header (describe tree)
    reject [ missing, first, second ] false []

    liftEffect (Ref.write changed local)

    let peer = { id: "server", host, port }
        exchange clientTree upload download = do
          received <- liftEffect (Ref.new [])
          Tcp.request peer { local: clientId, current: pure (indexTree clientTree) } \incoming ->
            Ref.modify_ (_ <> [ incoming ]) received
          expectBatches upload
          batches <- liftEffect (Ref.read received)
          unless (batches == download) $ throwError (error "Unexpected TCP response batches")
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
