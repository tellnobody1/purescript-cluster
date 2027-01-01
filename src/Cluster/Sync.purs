module Cluster.Sync (Identity, Session, Channel, maxPayload, exchange) where

import Prelude

import Cluster.Expansion (Known)
import Cluster.Expansion as Expansion
import Cluster.Membership (Membership, normalizeChange, validId)
import Cluster.Merkle (Summary, Tree)
import Cluster.Merkle as Merkle
import Cluster.Wire as Wire
import Data.Array as Array
import Data.Foldable (all, foldl)
import Data.List (List(..))
import Data.List as List
import Data.Map as Map
import Data.Maybe (Maybe(..), fromMaybe, maybe)
import Data.Nullable (toMaybe)
import Data.String.CodeUnits as String
import Data.Tuple (Tuple(..))
import Effect (Effect)
import Effect.Aff (Aff, error, throwError)
import Effect.Class (liftEffect)
import Proto.Message (Message, encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

type Identity = { clusterId :: String, nodeId :: String }
type Session = { local :: Identity, current :: Effect Tree }
type Channel = { send :: Uint8Array -> Aff Unit, receive :: Aff Uint8Array }

maxPayload :: Int
maxPayload = 64 * 1024

-- A maximal encoded change takes at most 160 bytes. A branch contains
-- at most 66 summaries, each under 160 bytes including its wrapper.
batchSize :: Int
batchSize = maxPayload / 160

readMessage :: forall a. Channel -> Message a -> Aff a
readMessage channel codec = do
  bytes <- channel.receive
  maybe (throwError (error "Malformed cluster sync message")) pure (toMaybe (codec.decode bytes))

type Pair = { here :: Tree, there :: Summary, ours :: Known, theirs :: Known }
-- Resolved ranges can release the branch proofs while awaiting transfer.
data Work = Expand Pair | Transfer Tree Summary

covers :: Summary -> Summary -> Boolean
covers parent child
  | child.count == 0 = parent.count > batchSize
  | otherwise = parent.count > 1 && String.take (String.length parent.prefix) child.prefix == parent.prefix

-- Both sides derive the same work from the two summaries. Split even a
-- completely missing subtree until its digest can be checked in one batch.
plan :: Pair -> List Work
plan pair@{ here, there } = case Merkle.summary here of
  local
    | local == there -> Nil
    | covers local there || covers there local -> List.singleton (Expand pair)
    | local.count == 0 || there.count == 0 -> List.singleton (Transfer here there)
    | local.prefix < there.prefix -> plan left <> plan right
    | local.prefix > there.prefix -> plan right <> plan left
    | otherwise -> List.singleton $ case compare (Tuple local.revision local.removed) (Tuple there.revision there.removed) of
        GT -> Transfer here (Merkle.summary Merkle.empty)
        LT -> Transfer Merkle.empty there
        EQ -> Transfer here there
  where
  left = pair { there = Merkle.summary Merkle.empty }
  right = pair { here = Merkle.empty }

-- Compressed paths need not have the same length. Split the ancestor
-- and pair its children by edge, including the empty edge for a terminal ID.
descend :: Pair -> List Work
descend pair@{ here, there } =
  let local = Merkle.summary here
      splitLocal = covers local there
      splitRemote = covers there local
      children = fromMaybe [] (Map.lookup there.prefix pair.theirs)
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
  cost (Transfer here there) = width here there
  take budget items pairs work = case work of
    Cons task tail | cost task <= budget ->
      let next = case task of
            Expand pair -> Cons pair pairs
            Transfer _ _ -> pairs
      in take (budget - cost task) (Cons task items) next tail
    _ -> { items: List.reverse items, pairs: Array.fromFoldable (List.reverse pairs), rest: work }

-- Each comparison stops at the first window with undisclosed branches.
-- The two peers derive the same window with incoming and outgoing swapped.
type Comparison =
  { items :: List Work, rest :: List Work
  , outgoing :: Array Tree, incoming :: Array Summary
  }

data Step = Done | Records (List Work) (List Work) | Compare Comparison

needsLocal :: Pair -> Boolean
needsLocal { here, there, ours } =
  let local = Merkle.summary here
  in covers local there && not (Map.member local.prefix ours)

needsRemote :: Pair -> Boolean
needsRemote { here, there, theirs } =
  covers there (Merkle.summary here) && not (Map.member there.prefix theirs)

prepare :: List Work -> Step
prepare Nil = Done
prepare work =
  let { items, pairs, rest } = window work
      outgoing = map _.here (Array.filter needsLocal pairs)
      incoming = map _.there (Array.filter needsRemote pairs)
  in if Array.null pairs then Records items rest
     else if Array.null outgoing && Array.null incoming then prepare (List.concatMap refine items <> rest)
     else Compare { items, rest, outgoing, incoming }
  where
  refine (Expand pair) = descend pair
  refine transfer = List.singleton transfer

-- Replace only the proof group that was missing. Other paths (including
-- a root waiting for its shorter counterpart to descend) keep their proofs.
disclose :: (Pair -> Pair) -> Comparison -> Step
disclose update comparison = prepare (map mark comparison.items <> comparison.rest)
  where
  mark (Expand pair) = Expand (update pair)
  mark transfer = transfer

type Packet = { expansion :: Wire.SyncBranches, next :: Step }

-- Pack the replies to as many already disclosed comparisons as fit. Only
-- the last group, where we need the peer's answer, can speculate further.
pack :: Int -> Step -> Aff Packet
pack capacity = go capacity []
  where
  stop branches next = pure { expansion: { branches, speculative: [] }, next }
  go remaining acc state@(Compare c) | not (Array.null c.outgoing) = do
    let group = map Expansion.branch c.outgoing
    bytes <- Expansion.size group
    if bytes > remaining then stop acc state
    else do
      let branches = acc <> group
          waiting = not (Array.null c.incoming)
          -- Allow one more byte for the length of a nonempty speculative group.
          room = if waiting then remaining - bytes - 1 else 0
      { speculative, known } <- Expansion.expand room c.outgoing group
      let next = disclose (\p -> if needsLocal p then p { ours = known } else p) c
      if waiting then pure { expansion: { branches, speculative }, next }
      else go (remaining - bytes) branches next
  go _ acc state = stop acc state

consume :: Step -> Wire.SyncBranches -> Aff Step
consume state { branches, speculative } = go state branches
  where
  go (Compare c) pending | not (Array.null c.incoming) = do
    let { before, after } = Array.splitAt (Array.length c.incoming) pending
        waiting = not (Array.null c.outgoing)
        extra = if Array.null after then speculative else []
    when (waiting && not (Array.null after)) (throwError (error "Premature Merkle branches"))
    when (not waiting && not (Array.null extra)) (throwError (error "Unexpected speculative branches"))
    known <- Expansion.verify c.incoming before extra
    let next = disclose (\p -> if needsRemote p then p { theirs = known } else p) c
    if Array.null after then pure next else go next after
  go _ _ = throwError (error "Unexpected Merkle branches")

-- Every resolved window fits one frame in each direction.
sendRanges :: Channel -> List Tree -> Aff Unit
sendRanges _ Nil = pure unit
sendRanges channel trees = do
  let changes = Array.fromFoldable (List.reverse (foldl flatten Nil trees))
  encode Wire.syncBatchCodec { changes } >>= channel.send
  where
  flatten acc tree = case Merkle.entry tree of
    Just entry -> Cons entry acc
    Nothing -> foldl flatten acc (Merkle.children tree)

-- Check the announced ranges while streaming, retaining only the right
-- edge of the current subtree. Never publish part of a malformed frame.
receiveRanges :: Channel -> (Membership -> Effect Unit) -> List Summary -> Aff Unit
receiveRanges channel apply = pump ""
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
  pump _ Nil = pure unit
  pump previous ranges = do
    { changes } <- readMessage channel Wire.syncBatchCodec
    unless (between 1 batchSize (Array.length changes)) (throwError (error "Invalid sync batch size"))
    let start = { ranges, seen: 0, builder: Merkle.start, previous, table: Map.empty }
    case Array.foldRecM insert start changes of
      Just next | next.seen == 0 -> do
        liftEffect (apply next.table)
        pump next.previous next.ranges
      _ -> throwError (error "Invalid Merkle membership batch")

walk :: Channel -> Boolean -> (Membership -> Effect Unit) -> Step -> Aff Unit
walk channel initiator apply = step initiator
  where
  step _ Done = pure unit
  step _ (Records items rest) = do
    let send = sendRanges channel (List.mapMaybe outgoing items)
        receive = receiveRanges channel apply (List.mapMaybe incoming items)
    if initiator then send *> receive else receive *> send
    step initiator (prepare rest)
  -- Alternate when both sides owe proofs. A peer with all the information
  -- it needs may keep sending, even across a frame boundary.
  step turn state@(Compare c)
    | Array.null c.incoming || (turn && not (Array.null c.outgoing)) = do
        -- Reserve the tag and zero length of the required speculative field.
        { expansion, next } <- pack (maxPayload - 2) state
        when (Array.null expansion.branches) (throwError (error "Merkle comparison exceeds frame limit"))
        encode Wire.syncBranchesCodec expansion >>= channel.send
        step false next
    | otherwise = do
        packet <- readMessage channel Wire.syncBranchesCodec
        consume state packet >>= step true

  outgoing (Transfer here _) | (Merkle.summary here).count > 0 = Just here
  outgoing _ = Nothing
  incoming (Transfer _ there) | there.count > 0 = Just there
  incoming _ = Nothing

exchange :: Channel -> Session -> Maybe String -> (Membership -> Effect Unit) -> Aff Unit
exchange channel { local, current } expected apply = do
  let advertise tree recipient firstLevel expansion = encode Wire.syncHeaderCodec
        { clusterId: local.clusterId, sender: local.nodeId, recipient
        , root: Merkle.summary tree, firstLevel, expansion
        }
      receive = do
        header@{ clusterId, sender, recipient } <- readMessage channel Wire.syncHeaderCodec
        unless (clusterId == local.clusterId && recipient == local.nodeId && validId sender
          && sender /= recipient && all (_ == sender) expected) $
          throwError (error "Invalid cluster sync header")
        pure header
      start here there ours theirs = prepare (plan { here, there, ours, theirs })
  case expected of
    Just peer -> do
      tree <- liftEffect current
      let first = Expansion.branch tree
      -- Even the widest first level plus 8 KiB fits in a header.
      { known, speculative } <- Expansion.expand Wire.speculativeBudget [ tree ] [ first ]
      advertise tree peer first { branches: [], speculative } >>= channel.send
      { root, firstLevel, expansion } <- receive
      theirs <- Expansion.verify [ root ] [ firstLevel ] []
      let initial = start tree root known theirs
      next <- if Array.null expansion.branches && Array.null expansion.speculative then pure initial
        else consume initial expansion
      walk channel true apply next
    Nothing -> do
      { root, firstLevel, expansion, sender } <- receive
      unless (Array.null expansion.branches) (throwError (error "Unexpected initial Merkle comparison"))
      theirs <- Expansion.verify [ root ] [ firstLevel ] expansion.speculative
      tree <- liftEffect current
      let first = Expansion.branch tree
          header = advertise tree sender first
          ours = Map.singleton (Merkle.summary tree).prefix first.children
      empty <- header { branches: [], speculative: [] }
      -- The nested expansion's length can grow from one to three bytes.
      packet <- pack (maxPayload - Bytes.length empty - 2) (start tree root ours theirs)
      header packet.expansion >>= channel.send
      walk channel false apply packet.next
