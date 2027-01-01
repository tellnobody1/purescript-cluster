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
import Data.Maybe (Maybe(..), maybe)
import Data.Nullable (notNull, toMaybe)
import Data.String.CodeUnits as String
import Effect.Aff (Aff, Milliseconds(..), attempt, delay, error, throwError)
import Effect.Aff.AVar as AVar
import Effect.Class (liftEffect)
import Effect.Exception (throw)
import Effect.Ref as Ref
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes
import Test.Cluster.Loopback (check)

data Proof = Header Int Int | Comparison Int Int | Plain
data Frame = More Proof Int | Final Proof Int

derive instance Eq Proof
derive instance Eq Frame

ack :: Frame
ack = Final Plain 0

describe :: Uint8Array -> Aff Frame
describe bytes = do
  check (Bytes.length bytes <= Sync.maxPayload) "Pipelined frame exceeded 64 KiB"
  case toMaybe (Wire.syncFrameCodec.decode bytes) of
    Nothing -> throwError (error "Unrecognized pipeline frame")
    Just { header, expansion, changes, finished } -> do
      group <- encode Wire.branchGroupCodec expansion.speculative
      check (Bytes.length group <= 8192) "Speculative branches exceeded 8 KiB"
      let required = Array.length expansion.branches
          extra = Array.length expansion.speculative
          proof = case toMaybe header of
            Just _ -> Header required extra
            Nothing | required == 0 && extra == 0 -> Plain
            Nothing -> Comparison required extra
      pure ((if finished then Final else More) proof (Array.length changes))

build :: Array Change -> Merkle.Tree
build = foldl (flip Merkle.insert) Merkle.empty

-- Two single-slot channels exercise backpressure and reveal mismatched
-- send/receive decisions. Check persistence at the instant the ack is sent.
exchange :: Merkle.Tree -> Array Change -> Boolean -> Aff (Array Frame)
exchange before changes upload = do
  requests <- AVar.empty
  responses <- AVar.empty
  frames <- liftEffect (Ref.new [])
  applied <- liftEffect (Ref.new [])
  let after = foldl (flip Merkle.insert) before changes
      recipient = if upload then "b" else "a"
      expected = map (\row -> { nodeId: recipient, row }) (Array.sortWith _.id changes)
      peer nodeId remote inbox outbox tree =
        let send bytes = do
              frame <- describe bytes
              when (frame == ack) do
                saved <- liftEffect (Ref.read applied)
                check (nodeId == recipient && saved == expected) "Acknowledged before persistence"
              liftEffect (Ref.modify_ (flip Array.snoc frame) frames)
              AVar.put bytes outbox
            session = { local: { clusterId: "test", nodeId }, current: pure tree }
            accept rows = Ref.modify_ (_ <> map (\row -> { nodeId, row }) (Array.fromFoldable rows)) applied
        in Sync.exchange { send, receive: AVar.take inbox, checkEnd: pure unit } session remote accept
      both = parSequence_
        [ peer "a" (Just "b") responses requests (if upload then after else before)
        , peer "b" Nothing requests responses (if upload then before else after)
        ]
  result <- parOneOf
    [ attempt both, delay (Milliseconds 5000.0) $> Left (error "Pipelined exchange stalled") ]
  either throwError pure result
  actual <- liftEffect (Ref.read applied)
  check (actual == expected) "Unexpected records or direction in pipelined repair"
  liftEffect (Ref.read frames)

branch :: Merkle.Tree -> Wire.Branch
branch tree = { children: map Merkle.summary (Merkle.children tree) }

replyHeader :: Merkle.Tree -> Wire.SyncFrame
replyHeader tree = Wire.emptyFrame
  { header = notNull
      { clusterId: "test", sender: "b", recipient: "a", root: Merkle.summary tree, firstLevel: branch tree } }

-- Reject invalid headers before replying or applying any record.
rejectHeader :: Merkle.Tree -> Merkle.Tree -> Maybe String -> Wire.SyncBranches -> Aff Unit
rejectHeader local remote target expansion = do
  let finished = target /= Nothing && Merkle.summary local == Merkle.summary remote
  bytes <- encode Wire.syncFrameCodec ((replyHeader remote) { expansion = expansion, finished = finished })
  writes <- liftEffect (Ref.new 0)
  let sent = Ref.modify_ (_ + 1) writes
      session = { local: { clusterId: "test", nodeId: "a" }, current: pure local }
      channel = { send: const (liftEffect sent), receive: pure bytes, checkEnd: pure unit }
  result <- attempt (Sync.exchange channel session target (const sent))
  count <- liftEffect (Ref.read writes)
  let initial = if target == Nothing then 0 else 1
  check (isLeft result && count == initial) "Accepted invalid Merkle expansion in the header"

-- A scripted peer distinguishes a missing ack from a sender that returns
-- as soon as it writes the final batch. A failed save must never send an ack.
acknowledgments :: Change -> Aff Unit
acknowledgments change = do
  let one = build [ change ]
      opening = More (Header 0 0) 0
      reject local replies expected shouldSave = do
        sent <- liftEffect (Ref.new [])
        reads <- liftEffect (Ref.new 0)
        attempted <- liftEffect (Ref.new false)
        let session = { local: { clusterId: "test", nodeId: "a" }, current: pure local }
            send bytes = do
              frame <- describe bytes
              liftEffect (Ref.modify_ (flip Array.snoc frame) sent)
            receive = do
              index <- liftEffect (Ref.modify (_ + 1) reads)
              maybe (throwError (error "Disconnected")) (encode Wire.syncFrameCodec)
                (Array.index replies (index - 1))
            failSave _ = Ref.write true attempted *> throw "Storage unavailable"
        result <- attempt (Sync.exchange { send, receive, checkEnd: pure unit } session (Just "b") failSave)
        actual <- liftEffect (Ref.read sent)
        tried <- liftEffect (Ref.read attempted)
        check (isLeft result && actual == expected && tried == shouldSave) "Invalid persistence acknowledgment"
      finished = Wire.emptyFrame { finished = true }
  for_ [ [], [ Wire.emptyFrame ], [ finished { changes = [ change ] } ]
       , [ (replyHeader Merkle.empty) { finished = true } ]
       , [ finished { expansion = { branches: [ branch one ], speculative: [] } } ] ] \suffix ->
    reject one ([ replyHeader Merkle.empty ] <> suffix) [ opening, Final Plain 1 ] false
  reject Merkle.empty [ (replyHeader one) { changes = [ change ] } ] [ opening ] false
  reject Merkle.empty [ (replyHeader one) { changes = [ change ], finished = true } ] [ opening ] true

verify :: Aff Unit
verify = do
  let row id = { id, host: "127.0.0.1", port: 7946, revision: 1.0, removed: false }
      newer id = (row id) { revision = 2.0 }
      chain = build (map row [ "a", "aa", "aaa", "aaaa", "aaaaa", "aaaaaa" ])
      subtree = Merkle.insert (row "aa") (Merkle.insert (row "aaa") Merkle.empty)
      tree = Merkle.insert (row "a") subtree
      siblings = foldl (flip Merkle.insert) subtree (map row [ "b", "bb" ])
      stale = { branches: [ branch subtree ], speculative: [] }
      alphabet = String.toCharArray "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_."
  rejectHeader tree (Merkle.insert (newer "aaa") tree) (Just "b") stale
  rejectHeader tree tree (Just "b") stale
  rejectHeader siblings siblings Nothing { branches: [], speculative: [ branch subtree ] }
  acknowledgments (row "a")

  equal <- exchange chain [] false
  check (equal == [ More (Header 0 4) 0, Final (Header 0 0) 0 ])
    "Identical membership should finish with the response header"

  -- Five branch levels, with only the deepest leaf changed.
  for_ [ true, false ] \upload -> do
    frames <- exchange chain [ newer "aaaaaa" ] upload
    let expected = if upload then [ More (Header 4 0) 0, Final Plain 1 ] else [ Final (Header 4 0) 1 ]
    check (frames == [ More (Header 0 4) 0 ] <> expected <> [ ack ])
      "Expected all four levels in the headers and a single persistence acknowledgment"

  -- One changed leaf among 50,000 five-digit IDs. Both headers can
  -- speculate one full level. Only the differing path needs replies.
  let member i = row ("member-" <> String.takeRight 5 ("0000" <> show i))
      members = build (map member (Array.range 0 49999))
      start = [ More (Header 0 5) 0, More (Header 2 10) 0, More (Comparison 3 0) 0 ]
  for_ [ true, false ] \upload -> do
    repair <- exchange members [ newer "member-09999" ] upload
    let expected = if upload then [ More (Comparison 1 0) 0, Final Plain 1 ] else [ Final (Comparison 1 0) 1 ]
    check (repair == start <> expected <> [ ack ])
      "Expected one acknowledged record, piggybacked when the responder has the newer version"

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
    frames <- exchange (build old) [ newer (stem <> "bx") ] true
    check (Array.head frames == Just (More (Header 0 (if fits then 1 else 0)) 0))
      "Speculative depth did not respect the exact encoded budget"
    if fits then do
      -- Both levels fit individually. Their combined size exceeds 8 KiB.
      nested <- exchange (build (Array.cons (row "p") old)) [ newer (stem <> "bx") ] false
      check (Array.head nested == Just (More (Header 0 1) 0)) "Expected expansion to stop after one level"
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
    frames <- exchange (build old) (map (\key -> newer (key <> "1")) keys) upload
    check (Array.head frames == Just (More (Header 0 0) 0)) "Expected no partial wide level"
    check (Array.elem (More (Comparison 6 0) 0) frames) "Expected a standalone comparison at the frame limit"

  -- The required group fits by itself but would overflow the response
  -- header when combined with the first level of 65 long prefixes.
  let large = do
        edge <- alphabet
        digit <- String.toCharArray "012345"
        let id = prefix <> "p" <> String.singleton edge <> String.singleton digit
        pure ((row id) { revision = 4294967294.0 })
  split <- exchange (build large) (map (\r -> r { revision = 4294967295.0 }) large) false
  check (split ==
    [ More (Header 0 0) 0, More (Header 0 0) 0, More (Comparison 65 0) 0
    , More (Comparison 65 0) 0, Final Plain 390, ack ])
    "Expected the wide proof and record batch to use separate frames"
