module Test.Cluster.Pipeline (verify) where

import Prelude

import Cluster.Membership (Change)
import Cluster.Merkle as Merkle
import Cluster.Sync as Sync
import Cluster.Wire as Wire
import Control.Parallel (parOneOf, parSequence_)
import Data.Array as Array
import Data.Either (Either(..), either, isLeft)
import Data.Foldable (foldl, for_)
import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe)
import Data.String.CodeUnits as String
import Effect.Aff (Aff, Milliseconds(..), attempt, delay, error, throwError)
import Effect.Aff.AVar as AVar
import Effect.Class (liftEffect)
import Effect.Ref as Ref
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes
import Test.Cluster.Loopback (check)

data Frame = Header Int Int | Comparison Int Int | Batch Int

derive instance Eq Frame

describe :: Uint8Array -> Aff Frame
describe bytes = do
  check (Bytes.length bytes <= Sync.maxPayload) "Pipelined frame exceeded 64 KiB"
  case toMaybe (Wire.syncHeaderCodec.decode bytes) of
    Just h -> describeExpansion Header h.expansion
    Nothing -> case toMaybe (Wire.syncBranchesCodec.decode bytes) of
      Just b -> describeExpansion Comparison b
      Nothing -> case toMaybe (Wire.syncBatchCodec.decode bytes) of
        Just b -> pure (Batch (Array.length b.changes))
        Nothing -> throwError (error "Unrecognized pipeline frame")
  where
  describeExpansion frame { branches, speculative } = do
    group <- encode Wire.branchGroupCodec speculative
    check (Bytes.length group <= 8192) "Speculative branches exceeded 8 KiB"
    pure (frame (Array.length branches) (Array.length speculative))

-- Two single-slot channels exercise backpressure and reveal mismatched
-- send/receive decisions. TCP's two completion markers are outside exchange.
exchange :: Array Change -> Array Change -> Boolean -> Aff (Array Frame)
exchange old changes upload = do
  requests <- AVar.empty
  responses <- AVar.empty
  frames <- liftEffect (Ref.new [])
  applied <- liftEffect (Ref.new [])
  let before = foldl (flip Merkle.insert) Merkle.empty old
      after = foldl (flip Merkle.insert) before changes
      peer nodeId remote inbox outbox tree =
        let send bytes = do
              frame <- describe bytes
              liftEffect (Ref.modify_ (flip Array.snoc frame) frames)
              AVar.put bytes outbox
            session = { local: { clusterId: "test", nodeId }, current: pure tree }
            accept rows = Ref.modify_ (_ <> map (\row -> { nodeId, row }) (Array.fromFoldable rows)) applied
        in Sync.exchange { send, receive: AVar.take inbox } session remote accept
      both = parSequence_
        [ peer "a" (Just "b") responses requests (if upload then after else before)
        , peer "b" Nothing requests responses (if upload then before else after)
        ]
  result <- parOneOf
    [ attempt both, delay (Milliseconds 5000.0) $> Left (error "Pipelined exchange stalled") ]
  either throwError pure result
  actual <- liftEffect (Ref.read applied)
  let recipient = if upload then "b" else "a"
  check (actual == map (\row -> { nodeId: recipient, row }) (Array.sortWith _.id changes))
    "Unexpected records or direction in pipelined repair"
  liftEffect (Ref.read frames)

branch :: Merkle.Tree -> Wire.Branch
branch tree = { children: map Merkle.summary (Merkle.children tree) }

-- Reject invalid headers before replying or applying any record.
rejectHeader :: Merkle.Tree -> Merkle.Tree -> Maybe String -> Wire.SyncBranches -> Aff Unit
rejectHeader local remote target expansion = do
  bytes <- encode Wire.syncHeaderCodec
    { clusterId: "test", sender: "b", recipient: "a", root: Merkle.summary remote
    , firstLevel: branch remote, expansion
    }
  writes <- liftEffect (Ref.new 0)
  let sent = Ref.modify_ (_ + 1) writes
      session = { local: { clusterId: "test", nodeId: "a" }, current: pure local }
      channel = { send: const (liftEffect sent), receive: pure bytes }
  result <- attempt (Sync.exchange channel session target (const sent))
  count <- liftEffect (Ref.read writes)
  let initial = if target == Nothing then 0 else 1
  check (isLeft result && count == initial) "Accepted invalid Merkle expansion in the header"

verify :: Aff Unit
verify = do
  let row id = { id, host: "127.0.0.1", port: 7946, revision: 1.0, removed: false }
      newer id = (row id) { revision = 2.0 }
      chain = map row [ "a", "aa", "aaa", "aaaa", "aaaaa", "aaaaaa" ]
      subtree = Merkle.insert (row "aa") (Merkle.insert (row "aaa") Merkle.empty)
      tree = Merkle.insert (row "a") subtree
      siblings = foldl (flip Merkle.insert) subtree (map row [ "b", "bb" ])
      stale = { branches: [ branch subtree ], speculative: [] }
      alphabet = String.toCharArray "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_."
  rejectHeader tree (Merkle.insert (newer "aaa") tree) (Just "b") stale
  rejectHeader tree tree (Just "b") stale
  rejectHeader siblings siblings Nothing { branches: [], speculative: [ branch subtree ] }

  -- Five branch levels, with only the deepest leaf changed.
  for_ [ true, false ] \upload -> do
    frames <- exchange chain [ newer "aaaaaa" ] upload
    check (frames == [ Header 0 4, Header 4 0, Batch 1 ])
      "Expected all four descendant levels in the headers"

  -- One changed leaf among 50,000 five-digit IDs. Both headers can
  -- speculate one full level. Only the differing path needs replies.
  let member i = row ("member-" <> String.takeRight 5 ("0000" <> show i))
  repair <- exchange (map member (Array.range 0 49999)) [ newer "member-09999" ] true
  check (repair == [ Header 0 5, Header 2 10, Comparison 3 0, Comparison 1 0, Batch 1 ])
    "Expected two headers, two comparisons and one record before the end markers"

  -- A single complete level fits exactly. Extending one leaf by one
  -- byte forces the comparison out of the initiator's header.
  for_ [ true, false ] \fits -> do
    let stem = String.fromCharArray (Array.replicate 80 'p')
        leaf edge = row (stem <> String.singleton edge <> (if fits && edge == 'a' then "" else "x"))
        leaves = map leaf alphabet
        group = [ branch (foldl (flip Merkle.insert) Merkle.empty leaves) ]
        old = Array.cons (row "z") leaves
    encoded <- encode Wire.branchGroupCodec group
    check (Bytes.length encoded == (if fits then 8192 else 8193)) "Incorrect boundary fixture size"
    frames <- exchange old [ newer (stem <> "bx") ] true
    check (Array.head frames == Just (Header 0 (if fits then 1 else 0)))
      "Speculative depth did not respect the exact encoded budget"
    if fits then do
      -- Both levels fit individually. Their combined size exceeds 8 KiB.
      nested <- exchange (Array.cons (row "p") old) [ newer (stem <> "bx") ] false
      check (Array.head nested == Just (Header 0 1)) "Expected expansion to stop after one level"
    else do
      let wide = foldl (flip Merkle.insert) Merkle.empty old
      rejectHeader wide wide Nothing { branches: [], speculative: group }

  -- Six branches of 65 long prefixes, each with two leaves. The current
  -- and following groups fit separately but cannot share a 64 KiB frame.
  let prefix = String.fromCharArray (Array.replicate 93 'p')
      keys = do
        group <- String.toCharArray "abcdef"
        edge <- alphabet
        pure (prefix <> String.singleton group <> String.singleton edge)
      old = Array.concatMap (\key -> [ row (key <> "0"), row (key <> "1") ]) keys
  for_ [ true, false ] \upload -> do
    frames <- exchange old (map (\key -> newer (key <> "1")) keys) upload
    check (Array.head frames == Just (Header 0 0)) "Expected no partial wide level"
    check (Array.elem (Comparison 6 0) frames) "Expected a standalone comparison at the frame limit"

  -- The required group fits by itself but would overflow the response
  -- header when combined with the first level of 65 long prefixes.
  let large = do
        edge <- alphabet
        digit <- String.toCharArray "012345"
        let id = prefix <> "p" <> String.singleton edge <> String.singleton digit
        pure ((row id) { revision = 4294967294.0 })
  split <- exchange large (map (\r -> r { revision = 4294967295.0 }) large) false
  check (split == [ Header 0 0, Header 0 0, Comparison 65 0, Comparison 65 0, Batch 390 ])
    "Expected the comparison to resume after the full response header"
