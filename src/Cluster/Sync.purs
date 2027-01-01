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
import Data.Maybe (Maybe(..), isNothing, maybe)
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

type Pair = { here :: Tree, there :: Summary }
type Roots = { local :: Summary, remote :: Summary, firstLevel :: Wire.Branch }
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
descend :: Pair -> Array Summary -> List Work
descend { here, there } children =
  let local = Merkle.summary here
      splitLocal = covers local there
      splitRemote = covers there local
      parent = if splitLocal then local.prefix else there.prefix
      key = Merkle.edge parent
      left tree = Tuple (key (Merkle.summary tree).prefix) { here: tree, there: Merkle.summary Merkle.empty }
      right info = Tuple (key info.prefix) { here: Merkle.empty, there: info }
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

branch :: Tree -> Wire.Branch
branch tree = { children: map Merkle.summary (Merkle.children tree) }

-- A comparison stops precisely where the peer's proofs are needed.
-- Once they are verified, the next window can be planned before replying.
type Group = Array Wire.Branch
data Step
  = Done
  | Records (List Work) (List Work)
  | Compare { outgoing :: Group, expected :: Int, advance :: Group -> Aff Step }

prepare :: Roots -> List Work -> Aff Step
prepare _ Nil = pure Done
prepare roots work = do
  let { items, pairs, rest } = window work
  if Array.null pairs then pure (Records items rest)
  else do
    let outgoing = Array.mapMaybe describe pairs
        expected = Array.length (Array.filter (isNothing <<< known) pairs)
        advance branches = do
          unless (Array.length branches == expected) (throwError (error "Unexpected branch count"))
          case refine items (List.fromFoldable branches) of
            Nothing -> throwError (error "Invalid Merkle branch")
            Just next -> prepare roots (next <> rest)
    if Array.null outgoing && expected == 0 then advance []
    else pure (Compare { outgoing, expected, advance })
  where
  -- Compressed roots can align at different depths. Reuse either header's
  -- children even if the other peer has already descended several times.
  describe { here, there }
    | covers (Merkle.summary here) there && Merkle.summary here /= roots.local = Just (branch here)
    | otherwise = Nothing
  known { here, there }
    | not (covers there (Merkle.summary here)) = Just []
    | there == roots.remote = Just roots.firstLevel.children
    | otherwise = Nothing
  refine Nil Nil = Just Nil
  refine (Cons (Expand pair) rest) remote = case known pair of
    Just children -> next children remote
    Nothing -> case remote of
      Cons { children } tail | Merkle.verify pair.there children -> next children tail
      _ -> Nothing
    where
    next children tail = (descend pair children <> _) <$> refine rest tail
  refine (Cons task@(Transfer _) rest) remote = Cons task <$> refine rest remote
  refine _ _ = Nothing

-- At most one group crosses a window boundary. Both peers know whose
-- group was included from the nonempty next field of the previous frame.
data Pipeline = Ready | Sent | Received Group

received :: Group -> Pipeline
received [] = Ready
received branches = Received branches

-- Size the actual encoding. Wide groups that do not fit together
-- restart the normal send order at the next window.
reply :: Channel -> (Group -> Aff Uint8Array) -> Step -> Aff Pipeline
reply channel packet next = do
  let extra = case next of
        Compare { outgoing } -> outgoing
        _ -> []
  bytes <- packet extra
  if Bytes.length bytes > maxPayload then (packet [] >>= channel.send) $> Ready
  else channel.send bytes $> (if Array.null extra then Ready else Sent)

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

walk :: Channel -> Boolean -> (Membership -> Effect Unit) -> Roots -> Pipeline -> Step -> Aff Unit
walk channel initiator apply roots = step
  where
  step Ready Done = pure unit
  step Ready (Records items rest) = do
    let send = sendRanges channel (List.mapMaybe outgoing items)
        receive = receiveRanges channel apply (List.mapMaybe incoming items)
    if initiator then send *> receive else receive *> send
    prepare roots rest >>= step Ready
  step phase (Compare comparison) = do
    let current = comparison.outgoing
        packet next = encode Wire.syncBranchesCodec { current, next }
        -- Our group was sent first. A reply may start the next comparison.
        await = if comparison.expected == 0 then comparison.advance [] >>= step Ready
          else do
            msg <- readMessage channel Wire.syncBranchesCodec
            next <- comparison.advance msg.current
            step (received msg.next) next
        -- Their group arrived first. Verify it before including any
        -- children from the next differences in our response.
        respond branches = do
          next <- comparison.advance branches
          state <- if Array.null current then pure Ready else reply channel packet next
          step state next
    case phase of
      Sent -> await
      Received branches -> respond branches
      -- After a record batch or a full frame, the initiator goes first
      -- unless only one side needs to send a group.
      Ready
        | Array.null current -> await
        | comparison.expected == 0 -> respond []
        | initiator -> (packet [] >>= channel.send) *> await
        | otherwise -> do
            msg <- readMessage channel Wire.syncBranchesCodec
            unless (Array.null msg.next) (throwError (error "Premature Merkle branches"))
            respond msg.current
  step _ _ = throwError (error "Unexpected Merkle branches before records or completion")

  outgoing (Transfer { here }) | (Merkle.summary here).count > 0 = Just here
  outgoing _ = Nothing
  incoming (Transfer { there }) | there.count > 0 = Just there
  incoming _ = Nothing

exchange :: Channel -> Session -> Maybe String -> (Membership -> Effect Unit) -> Aff Unit
exchange channel { local, current } expected apply = do
  let advertise tree recipient next = encode Wire.syncHeaderCodec
        { clusterId: local.clusterId, sender: local.nodeId, recipient
        , root: Merkle.summary tree, firstLevel: branch tree, next
        }
      receive = do
        header@{ clusterId, sender, recipient, root, firstLevel } <- readMessage channel Wire.syncHeaderCodec
        let valid = if root.count > 1 then Merkle.verify root firstLevel.children
              else Merkle.valid root && Array.null firstLevel.children
        unless (clusterId == local.clusterId && recipient == local.nodeId && validId sender
          && sender /= recipient && all (_ == sender) expected && valid) $
          throwError (error "Invalid cluster sync header")
        pure header
      start tree header initiator = do
        let roots = { local: Merkle.summary tree, remote: header.root, firstLevel: header.firstLevel }
        first <- prepare roots (plan { here: tree, there: header.root })
        phase <- if initiator then pure (received header.next)
          else reply channel (advertise tree header.sender) first
        walk channel initiator apply roots phase first
  case expected of
    Just peer -> do
      tree <- liftEffect current
      advertise tree peer [] >>= channel.send
      header <- receive
      start tree header true
    Nothing -> do
      header <- receive
      unless (Array.null header.next) (throwError (error "Unexpected branches in initial Merkle header"))
      tree <- liftEffect current
      start tree header false
