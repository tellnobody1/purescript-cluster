module Cluster.Sync (Identity, Session, Channel, maxPayload, exchange) where

import Prelude

import Cluster.Membership (Membership, normalizeChange, validId)
import Cluster.Merkle (Summary, Tree)
import Cluster.Merkle as Merkle
import Cluster.Wire as Wire
import Data.Array as Array
import Data.Foldable (all, foldl)
import Data.List (List(..))
import Data.List as List
import Data.Map as Map
import Data.Maybe (Maybe(..), isJust, maybe)
import Data.Nullable (toMaybe)
import Data.String.CodeUnits as String
import Data.Tuple (Tuple(..))
import Effect (Effect)
import Effect.Aff (Aff, error, throwError)
import Effect.Class (liftEffect)
import Proto.Message (Message, encode)
import Proto.Uint8Array (Uint8Array)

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

type Pair = { here :: Tree, there :: Summary }
data Work = Expand Pair | Transfer Pair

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
    | local.count == 0 || there.count == 0 -> List.singleton (Transfer pair)
    | local.prefix < there.prefix -> plan left <> plan right
    | local.prefix > there.prefix -> plan right <> plan left
    | otherwise -> List.singleton $ Transfer case compare (Tuple local.revision local.removed) (Tuple there.revision there.removed) of
        GT -> left
        LT -> right
        EQ -> pair
  where
  left = pair { there = Merkle.summary Merkle.empty }
  right = pair { here = Merkle.empty }

-- Compressed paths need not have the same length. Split the ancestor
-- and pair its children by edge, including the empty edge for a terminal ID.
descend :: Pair -> Wire.Branch -> Maybe (List Work)
descend { here, there } { children } = do
  let local = Merkle.summary here
      splitLocal = covers local there
      splitRemote = covers there local
      valid = if splitRemote then Merkle.verify there children else Array.null children
      parent = if splitLocal then local.prefix else there.prefix
      key = Merkle.edge parent
      left tree = Tuple (key (Merkle.summary tree).prefix) { here: tree, there: Merkle.summary Merkle.empty }
      right info = Tuple (key info.prefix) { here: Merkle.empty, there: info }
  if valid then
    let ours = if local.count == 0 then Map.empty
          else Map.fromFoldable (map left (if splitLocal then Merkle.children here else [ here ]))
        theirs = if there.count == 0 then Map.empty
          else Map.fromFoldable (map right (if splitRemote then children else [ there ]))
        aligned = Map.unionWith (\a b -> a { there = b.there }) ours theirs
    in Just (List.concatMap plan (List.fromFoldable aligned))
  else Nothing

-- Resolve nearby branches together, even when a few leaves separate
-- them. A branch has at most one child per ID character plus the terminal
-- edge, and each child accounts for at least one record. Budget for the
-- larger direction so peers choose identical windows without negotiation.
window :: List Work -> { items :: List Work, pairs :: Array Pair, rest :: List Work }
window = take batchSize Nil Nil
  where
  width { here, there } = max (Merkle.summary here).count there.count
  cost (Expand pair) = min 66 (width pair)
  cost (Transfer pair) = width pair
  take budget items pairs work = case work of
    Cons task tail | cost task <= budget ->
      let next = case task of
            Expand pair -> Cons pair pairs
            Transfer _ -> pairs
      in take (budget - cost task) (Cons task items) next tail
    _ -> { items: List.reverse items, pairs: Array.fromFoldable (List.reverse pairs), rest: work }

expand :: Channel -> Boolean -> List Work -> Array Pair -> Aff (List Work)
expand channel initiator items pairs = do
  let describe { here, there } =
        { children: if covers (Merkle.summary here) there then map Merkle.summary (Merkle.children here) else [] }
      local = map describe pairs
      send = unless (all (Array.null <<< _.children) local) $
        encode Wire.syncBranchesCodec { branches: local } >>= channel.send
      needsRemote { here, there } = covers there (Merkle.summary here)
      -- Replace each expansion in place to preserve ascending ID order.
      refine Nil Nil = Just Nil
      refine (Cons (Expand pair) rest) (Cons branch tail) = (<>) <$> descend pair branch <*> refine rest tail
      refine (Cons task@(Transfer _) rest) remote = Cons task <$> refine rest remote
      refine _ _ = Nothing
  when initiator send
  { branches } <- if all (not <<< needsRemote) pairs
    then pure { branches: map (const { children: [] }) pairs }
    else readMessage channel Wire.syncBranchesCodec
  unless (Array.length pairs == Array.length branches) (throwError (error "Unexpected branch count"))
  case refine items (List.fromFoldable branches) of
    Nothing -> throwError (error "Invalid Merkle branch")
    Just next -> do
      unless initiator send
      pure next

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

walk :: Channel -> Boolean -> (Membership -> Effect Unit) -> List Work -> Aff Unit
walk channel initiator apply = step
  where
  step Nil = pure unit
  step work = do
    let { items, pairs, rest } = window work
    if Array.null pairs then do
      let send = sendRanges channel (List.mapMaybe outgoing items)
          receive = receiveRanges channel apply (List.mapMaybe incoming items)
      if initiator then send *> receive else receive *> send
      step rest
    else do
      refined <- expand channel initiator items pairs
      step (refined <> rest)
  outgoing (Transfer { here }) | (Merkle.summary here).count > 0 = Just here
  outgoing _ = Nothing
  incoming (Transfer { there }) | there.count > 0 = Just there
  incoming _ = Nothing

exchange :: Channel -> Session -> Maybe String -> (Membership -> Effect Unit) -> Aff Unit
exchange channel { local, current } expected apply = do
  let advertise recipient = do
        tree <- liftEffect current
        encode Wire.syncHeaderCodec
          { clusterId: local.clusterId, sender: local.nodeId, recipient, root: Merkle.summary tree } >>= channel.send
        pure tree
      receive = do
        { clusterId, sender, recipient, root } <- readMessage channel Wire.syncHeaderCodec
        unless (clusterId == local.clusterId && recipient == local.nodeId && validId sender
          && sender /= recipient && all (_ == sender) expected && Merkle.valid root) $
          throwError (error "Invalid cluster sync header")
        pure { sender, root }
  pair <- case expected of
    Just peer -> do
      here <- advertise peer
      { root } <- receive
      pure { here, there: root }
    Nothing -> do
      { sender, root } <- receive
      here <- advertise sender
      pure { here, there: root }
  walk channel (isJust expected) apply (plan pair)
