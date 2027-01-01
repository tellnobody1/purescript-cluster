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

data Frame = Header Int | Comparison Int Int | Batch Int

derive instance Eq Frame

describe :: Uint8Array -> Aff Frame
describe bytes = do
  check (Bytes.length bytes <= Sync.maxPayload) "Pipelined frame exceeded 64 KiB"
  case toMaybe (Wire.syncHeaderCodec.decode bytes) of
    Just h -> pure (Header (Array.length h.next))
    Nothing -> case toMaybe (Wire.syncBranchesCodec.decode bytes) of
      Just b -> pure (Comparison (Array.length b.current) (Array.length b.next))
      Nothing -> case toMaybe (Wire.syncBatchCodec.decode bytes) of
        Just b -> pure (Batch (Array.length b.changes))
        Nothing -> throwError (error "Unrecognized pipeline frame")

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

-- Even a structurally valid group must match the differing parent in the
-- response. Reject it before sending a branch or applying any record.
rejectLookahead :: Merkle.Tree -> Merkle.Tree -> Wire.Branch -> Aff Unit
rejectLookahead local remote unexpected = do
  bytes <- encode Wire.syncHeaderCodec
    { clusterId: "test", sender: "b", recipient: "a", root: Merkle.summary remote
    , firstLevel: { children: map Merkle.summary (Merkle.children remote) }, next: [ unexpected ]
    }
  writes <- liftEffect (Ref.new 0)
  let sent = Ref.modify_ (_ + 1) writes
      session = { local: { clusterId: "test", nodeId: "a" }, current: pure local }
      channel = { send: const (liftEffect sent), receive: pure bytes }
  result <- attempt (Sync.exchange channel session (Just "b") (const sent))
  count <- liftEffect (Ref.read writes)
  check (isLeft result && count == 1) "Accepted invalid next branches in the header"

verify :: Aff Unit
verify = do
  let row id = { id, host: "127.0.0.1", port: 7946, revision: 1.0, removed: false }
      newer id = (row id) { revision = 2.0 }
      chain = map row [ "a", "aa", "aaa", "aaaa", "aaaaa", "aaaaaa" ]
      subtree = Merkle.insert (row "aa") (Merkle.insert (row "aaa") Merkle.empty)
      tree = Merkle.insert (row "a") subtree
      stale = { children: map Merkle.summary (Merkle.children subtree) }
  rejectLookahead tree (Merkle.insert (newer "aaa") tree) stale
  rejectLookahead tree tree stale

  -- Five branch levels, with only the deepest leaf changed.
  for_ [ true, false ] \upload -> do
    frames <- exchange chain [ newer "aaaaaa" ] upload
    check (frames ==
      [ Header 0, Header 1, Comparison 1 1, Comparison 1 1
      , Comparison 1 1, Comparison 1 0, Batch 1
      ]) "Expected each comparison to piggyback the next differing level"

  -- Six branches of 65 long prefixes, each with two leaves. The current
  -- and following groups fit separately but cannot share a 64 KiB frame.
  let prefix = String.fromCharArray (Array.replicate 93 'p')
      keys = do
        group <- String.toCharArray "abcdef"
        edge <- String.toCharArray "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_."
        pure (prefix <> String.singleton group <> String.singleton edge)
      old = Array.concatMap (\key -> [ row (key <> "0"), row (key <> "1") ]) keys
  for_ [ true, false ] \upload -> do
    frames <- exchange old (map (\key -> newer (key <> "1")) keys) upload
    check (Array.elem (Comparison 6 0) frames) "Expected a standalone comparison at the frame limit"
