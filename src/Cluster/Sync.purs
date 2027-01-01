module Cluster.Sync (Identity, Session, Channel, Apply, Incoming, maxPayload, initiate, accept) where

import Prelude

import Cluster.Expansion (Known)
import Cluster.Expansion as Expansion
import Cluster.Hints (Hints)
import Cluster.Hints as Hints
import Cluster.Membership (Change, Membership, normalizeChange, validId)
import Cluster.Merkle (Summary, Tree)
import Cluster.Merkle as Merkle
import Cluster.Reconcile as Reconcile
import Cluster.Wire as Wire
import Data.Array as Array
import Data.Foldable (any, foldl, for_)
import Data.List (List(..))
import Data.List as List
import Data.Map as Map
import Data.Maybe (Maybe(..), fromMaybe, isJust, maybe)
import Data.Nullable (Nullable, notNull, null, toMaybe)
import Data.String.CodeUnits as String
import Data.Tuple (Tuple(..))
import Effect (Effect)
import Effect.Aff (Aff, error, throwError)
import Effect.Class (liftEffect)
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

type Identity = { clusterId :: String, nodeId :: String }
type Session = { local :: Identity, current :: Effect Reconcile.Index }
type Channel = { send :: Uint8Array -> Aff Unit, receive :: Aff Uint8Array, checkEnd :: Aff Unit }

maxPayload :: Int
maxPayload = 64 * 1024

-- A maximal encoded change takes at most 160 bytes. A branch contains
-- at most 66 summaries, each under 160 bytes including its wrapper.
batchSize :: Int
batchSize = maxPayload / 160

readFrame :: Channel -> Aff Wire.SyncFrame
readFrame channel = do
  bytes <- channel.receive
  maybe (throwError (error "Malformed cluster sync frame")) pure (toMaybe (Wire.syncFrameCodec.decode bytes))

type Pair = { here :: Tree, there :: Summary, ours :: Known, theirs :: Known }

type Range =
  { here :: Tree, there :: Summary
  , sent :: Boolean, received :: Maybe Change
  }

data Work = Expand Pair | Transfer Range

-- A candidate can satisfy a transfer only after the ordinary comparison
-- has selected that exact leaf. Keep the same window cost on both peers.
transfer :: Pair -> Work
transfer { here, there, ours, theirs } =
  let local = Merkle.summary here
      sent = local.count == 1 && Map.member local.prefix ours.leaves
      received = if there.count == 1 then Map.lookup there.prefix theirs.leaves else Nothing
  in Transfer
       { here: if sent then Merkle.empty else here
       , there: if isJust received then Merkle.summary Merkle.empty else there
       , sent, received
       }

inside :: Summary -> String -> Boolean
inside parent = (_ == parent.prefix) <<< String.take (String.length parent.prefix)

covers :: Known -> Summary -> Summary -> Boolean
covers known parent child
  | parent.count <= 1 = false
  | child.count > 0 = inside parent child.prefix
  -- Descend an otherwise transferable missing range if some of its
  -- records have already arrived inline. Never request those rows again.
  | otherwise = parent.count > batchSize ||
      (Map.member parent.prefix known.branches && maybe false (inside parent <<< _.key)
        (Map.lookupGE parent.prefix known.leaves))

-- Both sides derive the same work from the two summaries. Split even a
-- completely missing subtree until its digest can be checked in one batch.
plan :: Pair -> List Work
plan pair@{ here, there } = case Merkle.summary here of
  local
    | local == there -> Nil
    | covers pair.ours local there || covers pair.theirs there local -> List.singleton (Expand pair)
    | local.count == 0 || there.count == 0 -> List.singleton (transfer pair)
    | local.prefix < there.prefix -> plan left <> plan right
    | local.prefix > there.prefix -> plan right <> plan left
    | otherwise -> List.singleton $ case compare (Tuple local.revision local.removed) (Tuple there.revision there.removed) of
        GT -> transfer left
        LT -> transfer right
        EQ -> transfer pair
  where
  left = pair { there = Merkle.summary Merkle.empty }
  right = pair { here = Merkle.empty }

-- Compressed paths need not have the same length. Split the ancestor
-- and pair its children by edge, including the empty edge for a terminal ID.
descend :: Pair -> List Work
descend pair@{ here, there } =
  let local = Merkle.summary here
      splitLocal = covers pair.ours local there
      splitRemote = covers pair.theirs there local
      children = fromMaybe [] (Map.lookup there.prefix pair.theirs.branches)
      parent = if splitLocal then local.prefix else there.prefix
      key = Merkle.edge parent
      left tree = Tuple (key (Merkle.summary tree).prefix) (pair { here = tree, there = Merkle.summary Merkle.empty })
      right info = Tuple (key info.prefix) (pair { here = Merkle.empty, there = info })
      ours = if local.count == 0 then Map.empty
        else Map.fromFoldable (map left (if splitLocal then Merkle.children here else [ here ]))
      theirs = if there.count == 0 then Map.empty
        else Map.fromFoldable (map right (if splitRemote then children else [ there ]))
      aligned = Map.unionWith (\a b -> a { there = b.there }) ours theirs
  in List.concatMap plan (List.fromFoldable aligned)

-- Resolve nearby branches together, even when a few leaves separate
-- them. A branch has at most one child per ID character plus the terminal
-- edge, and each child accounts for at least one record. Budget for the
-- larger direction so peers choose identical windows without negotiation.
window :: List Work -> { items :: List Work, pairs :: Array Pair, rest :: List Work }
window = take batchSize Nil Nil
  where
  width here there = max (Merkle.summary here).count there.count
  cost (Expand { here, there }) = min 66 (width here there)
  cost (Transfer r) = max 1 (width r.here r.there)
  take budget items pairs work = case work of
    Cons task tail | cost task <= budget ->
      let next = case task of
            Expand pair -> Cons pair pairs
            Transfer _ -> pairs
      in take (budget - cost task) (Cons task items) next tail
    _ -> { items: List.reverse items, pairs: Array.fromFoldable (List.reverse pairs), rest: work }

-- Each comparison stops at the first window with undisclosed branches.
-- The two peers derive the same window with incoming and outgoing swapped.
type Comparison =
  { items :: List Work, rest :: List Work
  , outgoing :: Array Tree, incoming :: Array Summary
  }

type Ranges =
  { outgoing :: List Tree, incoming :: List Summary
  , inline :: Membership, sent :: Boolean
  , previous :: String, rest :: List Work
  }

data Step = Done | Records Ranges | Compare Comparison

complete :: Step -> Boolean
complete Done = true
complete _ = false

needsLocal :: Pair -> Boolean
needsLocal { here, there, ours } =
  let local = Merkle.summary here
  in covers ours local there && not (Map.member local.prefix ours.branches)

needsRemote :: Pair -> Boolean
needsRemote { here, there, theirs } =
  covers theirs there (Merkle.summary here) && not (Map.member there.prefix theirs.branches)

prepare :: List Work -> Step
prepare Nil = Done
prepare work =
  let { items, pairs, rest } = window work
      outgoing = map _.here (Array.filter needsLocal pairs)
      incoming = map _.there (Array.filter needsRemote pairs)
  in if Array.null pairs then Records
       { outgoing: List.mapMaybe local items, incoming: List.mapMaybe remote items
       , inline: foldl collect Map.empty items, sent: any offered items
       , previous: "", rest
       }
     else if Array.null outgoing && Array.null incoming then prepare (List.concatMap refine items <> rest)
     else Compare { items, rest, outgoing, incoming }
  where
  local (Transfer { here }) | (Merkle.summary here).count > 0 = Just here
  local _ = Nothing
  remote (Transfer { there }) | there.count > 0 = Just there
  remote _ = Nothing
  collect table (Transfer { received: Just row }) = Map.insert row.id row table
  collect table _ = table
  offered (Transfer r) = r.sent
  offered _ = false
  refine (Expand pair) = descend pair
  refine task = List.singleton task

-- Replace only the proof group that was missing. Other paths (including
-- a root waiting for its shorter counterpart to descend) keep their proofs.
disclose :: (Pair -> Pair) -> Comparison -> Step
disclose update comparison = prepare (map mark comparison.items <> comparison.rest)
  where
  mark (Expand pair) = Expand (update pair)
  mark task = task

type Packet = { expansion :: Wire.SyncBranches, target :: Int, next :: Step }

-- Pack the replies to as many already disclosed comparisons as fit. Only
-- the last group, where we need the peer's answer, can speculate further.
pack :: Hints -> Int -> Step -> Aff Packet
pack hints capacity = go capacity []
  where
  stop branches next = pure { expansion: { branches, speculative: [] }, target: 0, next }
  go remaining acc state@(Compare c) | not (Array.null c.outgoing) = do
    let waiting = not (Array.null c.incoming)
        budget = if waiting then Wire.speculativeBudget else 0
        { value: group, accum: left } = Expansion.select budget c.outgoing
    bytes <- Expansion.size group
    if bytes > remaining then stop acc state
    else do
      let branches = acc <> group
          target = Hints.target hints c.outgoing c.incoming
          -- Allow one more byte for the length of a nonempty speculative group.
          room = min left (remaining - bytes - 1) - Wire.targetSize target
      { speculative, known } <- Expansion.expand room target c.outgoing group
      let next = disclose (\p -> if needsLocal p then p { ours = known } else p) c
      if waiting then pure
        { expansion: { branches, speculative }, target: if Array.null speculative then 0 else target, next }
      else go (remaining - bytes) branches next
  go _ acc state = stop acc state

consume :: Step -> Int -> Wire.SyncBranches -> Aff Step
consume state target { branches, speculative } = go state branches
  where
  go (Compare c) pending | not (Array.null c.incoming) = do
    let { before, after } = Array.splitAt (Array.length c.incoming) pending
        waiting = not (Array.null c.outgoing)
        extra = if Array.null after then speculative else []
    when (waiting && not (Array.null after)) (throwError (error "Premature Merkle branches"))
    when (not waiting && (not (Array.null extra) || any (not <<< Array.null <<< _.leaves) before))
      (throwError (error "Unexpected speculative branches"))
    { known } <- Expansion.verify (if Array.null after then target else 0) c.incoming before extra
    let next = disclose (\p -> if needsRemote p then p { theirs = known } else p) c
    if Array.null after then pure next else go next after
  go _ _ = throwError (error "Unexpected Merkle branches")

records :: List Tree -> Array Change
records trees = Array.fromFoldable (List.reverse (foldl flatten Nil trees))
  where
  flatten acc tree = case Merkle.entry tree of
    Just entry -> Cons entry acc
    Nothing -> foldl flatten acc (Merkle.children tree)

-- Retain only the right edge of the subtree under verification. A frame
-- can end between verified ranges, never in the middle of a range.
verifyRecords :: Ranges -> Array Change -> Aff { table :: Membership, next :: Step }
verifyRecords ranges changes = do
  unless (between 1 batchSize (Array.length changes)) (throwError (error "Invalid sync batch size"))
  let start = { ranges: ranges.incoming, seen: 0, builder: Merkle.start, previous: ranges.previous, table: Map.empty }
  case Array.foldRecM insert start changes of
    Just result | result.seen == 0 ->
      pure { table: result.table, next: Records (ranges { incoming = result.ranges, previous = result.previous }) }
    _ -> throwError (error "Invalid Merkle membership batch")
  where
  insert state raw = do
    entry <- normalizeChange raw
    case state.ranges of
      Cons head tail
        | entry.id > state.previous
        , String.take (String.length head.prefix) entry.id == head.prefix ->
            let builder = Merkle.appendEntry state.builder entry
                seen = state.seen + 1
                table = Map.insert entry.id entry state.table
            in if seen < head.count then Just (state { previous = entry.id, seen = seen, builder = builder, table = table })
               else if Merkle.finish builder == head then
                 Just { ranges: tail, seen: 0, builder: Merkle.start, previous: entry.id, table }
               else Nothing
      _ -> Nothing

ack :: Wire.SyncFrame
ack = Wire.emptyFrame { finished = true }

awaitAck :: Channel -> Aff Unit
awaitAck channel = do
  reply <- readFrame channel
  unless (reply == ack) (throwError (error "Expected persistence acknowledgment"))
  channel.checkEnd

-- The final proof can resolve whole windows of previously offered leaves.
-- Drain these in ID order before replying. In a partial incoming batch,
-- hold back candidates beyond the last verified range. Both peers know
-- whether a final frame still needs a separate persistence acknowledgment.
type Resolution = { next :: Step, saves :: List Membership, sent :: Boolean }

resolve :: Membership -> Step -> Resolution
resolve = go Nil false
  where
  save table batches = if Map.isEmpty table then batches else Cons table batches
  done next batches sent = { next, saves: List.reverse batches, sent }
  go batches sent table (Records r) =
    let receivedAll = List.null r.incoming
        sentAll = List.null r.outgoing
        ready = if receivedAll then r.inline else Map.filterKeys (_ <= r.previous) r.inline
        pending = if receivedAll then Map.empty else Map.filterKeys (_ > r.previous) r.inline
        saves = save (Map.union table ready) batches
        delivered = sent || (sentAll && r.sent)
    in if receivedAll && sentAll then go saves delivered Map.empty (prepare r.rest)
       else done (Records (r { inline = pending, sent = r.sent && not sentAll })) saves delivered
  go batches sent table next = done next (save table batches) sent

-- A reply acknowledges previous saves. When several frames travel in
-- one direction, even a final proof may still need a persistence reply.
type Progress = { next :: Step, pending :: Boolean }

-- A reply can resolve several comparisons and the records they identify.
-- Size the actual combined frame. If it would overflow, leave the ranges
-- pending and send only the header or proofs on this turn.
sendFrame :: Channel -> (Membership -> Effect Unit) -> Nullable Wire.SyncHeader -> Hints -> Progress -> Aff Progress
sendFrame channel apply header hints { next: state, pending } = do
  let base = Wire.emptyFrame { header = header }
  packet <- case state of
    Compare _ -> do
      empty <- encode Wire.syncFrameCodec base
      -- Allow the expansion length prefix to grow from one to three bytes.
      pack hints (maxPayload - Bytes.length empty - 2) state
    _ -> pure { expansion: base.expansion, target: 0, next: state }
  let frame = base { expansion = packet.expansion, target = packet.target }
      send changes resolution = encode Wire.syncFrameCodec
        (frame { changes = changes, finished = complete resolution.next })
      commit bytes { next, saves, sent } = do
        let outstanding = pending || sent
            offers = any (not <<< Array.null <<< _.leaves)
        -- A buffered reply cannot confirm a write or candidate we have
        -- yet to send, even when the reply itself will carry a proof.
        when (complete next || outstanding || offers frame.expansion.branches
          || offers frame.expansion.speculative) channel.checkEnd
        liftEffect (for_ saves apply)
        channel.send bytes
        when (complete next && outstanding) (awaitAck channel)
        pure { next, pending: outstanding }
      proofOnly = do
        when (toMaybe header == Nothing && Array.null packet.expansion.branches)
          (throwError (error "Sync window exceeds frame limit"))
        let result = resolve Map.empty packet.next
        bytes <- send [] result
        commit bytes result
  case packet.next of
    Records ranges | not (List.null ranges.outgoing) -> do
      let result = resolve Map.empty (Records (ranges { outgoing = Nil, sent = true }))
      bytes <- send (records ranges.outgoing) result
      if Bytes.length bytes > maxPayload then proofOnly else commit bytes result
    _ -> proofOnly

-- Validate the entire frame, including its completion flag, before
-- applying any change. A proof that completes a prior inline offer can
-- itself acknowledge its save, without resending the winning records.
acceptFrame :: Channel -> (Membership -> Effect Unit) -> Progress -> Wire.SyncFrame -> Aff Progress
acceptFrame channel apply { next: state, pending } frame = do
  let { expansion, changes, finished } = frame
  afterProof <- if Array.null expansion.branches && Array.null expansion.speculative && frame.target == 0
    then pure state
    else consume state frame.target expansion
  { table, next } <- case afterProof of
    _ | Array.null changes -> pure { table: Map.empty, next: afterProof }
    Records ranges -> verifyRecords ranges changes
    _ -> throwError (error "Unexpected sync records")
  let result = resolve table next
      outstanding = pending || not (List.null result.saves)
  unless (finished == complete result.next) (throwError (error "Incorrect sync completion flag"))
  when finished channel.checkEnd
  liftEffect (for_ result.saves apply)
  when (finished && outstanding) (encode Wire.syncFrameCodec ack >>= channel.send)
  pure { next: result.next, pending: outstanding }

-- Both sides compute the same next turn. Alternate when both owe work.
-- Otherwise the only peer with something to contribute keeps sending.
walk :: Channel -> (Membership -> Effect Unit) -> Boolean -> Progress -> Aff Unit
walk channel apply = step
  where
  step _ { next: Done } = pure unit
  step turn { next, pending } =
    if sending turn next then
      sendFrame channel apply null Map.empty { next, pending: not turn && pending } >>= step false
    else do
      frame <- readFrame channel
      when (isJust (toMaybe frame.header) || Bytes.length frame.hints /= 0 || frame.target /= 0
        || Bytes.length frame.buckets /= 0 || frame.reconciled
        || (Array.null frame.expansion.branches && Array.null frame.changes))
        (throwError (error "Expected a comparison or membership records"))
      acceptFrame channel apply { next, pending: turn && pending } frame >>= step true
  sending turn (Compare c) = Array.null c.incoming || (turn && not (Array.null c.outgoing))
  sending turn (Records ranges) = List.null ranges.incoming || (turn && not (List.null ranges.outgoing))
  sending _ Done = false

-- A successful XOR reply commits to the winning tree. It either acknowledges
-- the initiator's view exactly or carries one independently verifiable row.
acceptRepair :: Channel -> (Membership -> Effect Unit) -> Reconcile.Index -> Summary -> Wire.SyncFrame -> Aff Unit
acceptRepair channel apply index root frame = do
  let invalid = throwError (error "Invalid XOR reconciliation reply")
  unless (frame == ack { header = frame.header, changes = frame.changes, reconciled = true }) invalid
  channel.checkEnd
  case frame.changes of
    [] | Merkle.summary index.tree == root -> pure unit
    [ row ] | Reconcile.verifyWinner index root row -> do
      liftEffect (apply (Map.singleton row.id row))
      encode Wire.syncFrameCodec ack >>= channel.send
    _ -> invalid

type Apply = Membership -> Effect Unit
type Incoming = { sender :: String, ticket :: String, run :: Apply -> Aff Unit }

advertise :: Identity -> String -> Tree -> String -> Wire.Branch -> Nullable Wire.SyncHeader
advertise local ticket tree recipient firstLevel = notNull
  { clusterId: local.clusterId, sender: local.nodeId, recipient
  , root: Merkle.summary tree, firstLevel, ticket
  }

receiveHeader :: Channel -> Identity -> Aff { header :: Wire.SyncHeader, frame :: Wire.SyncFrame }
receiveHeader channel local = do
  frame <- readFrame channel
  case toMaybe frame.header of
    Just header@{ clusterId, sender, recipient }
      | clusterId == local.clusterId && recipient == local.nodeId && validId sender
      , sender /= recipient -> pure { header, frame }
    _ -> throwError (error "Invalid cluster sync header")

begin :: Tree -> Summary -> Known -> Known -> Progress
begin here there ours theirs = { next: prepare (plan { here, there, ours, theirs }), pending: false }

initiate :: Channel -> Session -> String -> String -> Apply -> Aff Unit
initiate channel { local, current } peer ticket apply = do
  index@{ tree } <- liftEffect current
  let { value: first, accum: room } = Expansion.offer Wire.speculativeBudget tree
  -- Even the widest first level plus 8 KiB fits in a header.
  { known, speculative, frontier, remaining } <- Expansion.expand room 0 [ tree ] [ first ]
  let buckets = if Array.null frontier then Wire.emptyFrame.buckets else Reconcile.offer remaining index
      hints = Hints.encode (remaining - Wire.vectorSize (Bytes.length buckets)) frontier
  channel.checkEnd
  encode Wire.syncFrameCodec (Wire.emptyFrame
    { header = advertise local ticket tree peer first, expansion = { branches: [], speculative }
    , hints = hints, buckets = buckets
    }) >>= channel.send
  { header, frame } <- receiveHeader channel local
  unless (header.sender == peer && header.ticket == ticket) (throwError (error "Unexpected sync peer or ticket"))
  when (Bytes.length frame.hints /= 0 || (frame.target /= 0 && Bytes.length hints == 0)
    || Bytes.length frame.buckets /= 0 || (frame.reconciled && Bytes.length buckets == 0))
    (throwError (error "Unexpected Merkle routing in reply"))
  unless (Array.null header.firstLevel.leaves) (throwError (error "Unexpected inline reply header"))
  reply <- Expansion.verify 0 [ header.root ] [ header.firstLevel ] []
  if frame.reconciled then acceptRepair channel apply index header.root frame
  else do
    let initial = begin tree header.root known reply.known
    acceptFrame channel apply initial frame >>= walk channel apply true

-- Route the opening to the right tick before any persistence can occur.
-- The ordinary and invited paths use the same verifier and acknowledgments.
accept :: Channel -> Session -> Aff Incoming
accept channel { local, current } = do
  { header, frame } <- receiveHeader channel local
  let reply tree = advertise local header.ticket tree header.sender
      respond tree changes = encode Wire.syncFrameCodec (ack
        { header = reply tree (Expansion.branch tree), changes = changes, reconciled = true })
        >>= channel.send
  unless (Array.null frame.expansion.branches && Array.null frame.changes && not frame.finished
    && frame.target == 0 && not frame.reconciled)
    (throwError (error "Unexpected initial sync contents"))
  opening <- Expansion.verify 0 [ header.root ] [ header.firstLevel ] frame.expansion.speculative
  hints <- maybe (throwError (error "Invalid Merkle hints")) pure (Hints.decode frame.hints opening.frontier)
  let run apply = do
        index@{ tree } <- liftEffect current
        case Reconcile.recover index header.root frame.buckets of
          Just (Reconcile.Receive row winner) -> do
            channel.checkEnd
            liftEffect (apply (Map.singleton row.id row))
            respond winner []
          Just (Reconcile.Send row) -> do
            channel.checkEnd
            respond tree [ row ]
            awaitAck channel
          Nothing -> do
            let first = Expansion.branch tree
                ours = { branches: Map.singleton (Merkle.summary tree).prefix first.children, leaves: Map.empty }
                initial = begin tree header.root ours opening.known
            sendFrame channel apply (reply tree first) hints initial >>= walk channel apply false
  pure { sender: header.sender, ticket: header.ticket, run }
