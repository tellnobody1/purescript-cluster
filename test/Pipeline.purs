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
import Effect.Exception (message, throw)
import Effect.Ref as Ref
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes
import Test.Cluster.Loopback (check)

-- Required branches, speculative branches, and total inline records.
data Proof = Header Int Int Int | Comparison Int Int Int | Plain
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
    Just frame@{ header, expansion, changes, finished } -> do
      check (maybe false (_ <= 8192) (Wire.speculativeSize frame)) "Speculation exceeded 8 KiB"
      let required = Array.length expansion.branches
          extra = Array.length expansion.speculative
          inline = foldl (\n b -> n + Array.length b.leaves) 0 (expansion.branches <> expansion.speculative)
          proof = case toMaybe header of
            Just h -> Header required extra (inline + Array.length h.firstLevel.leaves)
            Nothing | required == 0 && extra == 0 -> Plain
            Nothing -> Comparison required extra inline
      pure ((if finished then Final else More) proof (Array.length changes))

build :: Array Change -> Merkle.Tree
build = foldl (flip Merkle.insert) Merkle.empty

type Side = { tree :: Merkle.Tree, expected :: Array Change }

-- Two single-slot channels exercise backpressure and reveal mismatched
-- send/receive decisions. The final proof itself can acknowledge a save.
exchangePeers :: Side -> Side -> Boolean -> Aff (Array Frame)
exchangePeers client server dropAck = do
  requests <- AVar.empty
  responses <- AVar.empty
  frames <- liftEffect (Ref.new [])
  let disconnected = "Dropped persistence acknowledgment"
      peer nodeId remote inbox outbox { tree, expected } = do
        applied <- liftEffect (Ref.new [])
        let verifySaves = do
              saved <- liftEffect (Ref.read applied)
              check (saved == expected) "Unexpected or uncommitted records in pipelined repair"
            send bytes = do
              frame <- describe bytes
              case frame of
                Final _ 0 -> verifySaves
                _ -> pure unit
              liftEffect (Ref.modify_ (flip Array.snoc frame) frames)
              AVar.put (if dropAck && frame == ack then Nothing else Just bytes) outbox
            receive = AVar.take inbox >>= maybe (throwError (error disconnected)) pure
            session = { local: { clusterId: "test", nodeId }, current: pure tree }
            accept rows = Ref.modify_ (_ <> Array.fromFoldable rows) applied
        Sync.exchange { send, receive, checkEnd: pure unit } session remote accept
        verifySaves
      both = parSequence_
        [ peer "a" (Just "b") responses requests client
        , peer "b" Nothing requests responses server
        ]
  result <- parOneOf
    [ attempt both, delay (Milliseconds 5000.0) $> Left (error "Pipelined exchange stalled") ]
  if dropAck then check (either ((_ == disconnected) <<< message) (const false) result)
    "Returned without waiting for the earlier batch's persistence acknowledgment"
  else either throwError pure result
  liftEffect (Ref.read frames)

exchange :: Merkle.Tree -> Array Change -> Boolean -> Aff (Array Frame)
exchange before changes upload =
  let sender = { tree: foldl (flip Merkle.insert) before changes, expected: [] }
      recipient = { tree: before, expected: Array.sortWith _.id changes }
  in if upload then exchangePeers sender recipient false else exchangePeers recipient sender false

branch :: Merkle.Tree -> Wire.Branch
branch tree = { children: map Merkle.summary (Merkle.children tree), leaves: [] }

replyHeader :: Merkle.Tree -> Wire.SyncFrame
replyHeader tree = inlineHeader tree (branch tree)

inlineHeader :: Merkle.Tree -> Wire.Branch -> Wire.SyncFrame
inlineHeader tree firstLevel = Wire.emptyFrame
  { header = notNull { clusterId: "test", sender: "b", recipient: "a", root: Merkle.summary tree, firstLevel } }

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
      opening = More (Header 0 0 0) 0
      reject target local replies expected shouldSave = do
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
        result <- attempt (Sync.exchange { send, receive, checkEnd: pure unit } session target failSave)
        actual <- liftEffect (Ref.read sent)
        tried <- liftEffect (Ref.read attempted)
        check (isLeft result && actual == expected && tried == shouldSave) "Invalid persistence acknowledgment"
      finished = Wire.emptyFrame { finished = true }
  for_ [ [], [ Wire.emptyFrame ], [ finished { changes = [ change ] } ]
       , [ (replyHeader Merkle.empty) { finished = true } ]
       , [ finished { expansion = { branches: [ branch one ], speculative: [] } } ] ] \suffix ->
    reject (Just "b") one ([ replyHeader Merkle.empty ] <> suffix) [ opening, Final Plain 1 ] false
  reject (Just "b") Merkle.empty [ (replyHeader one) { changes = [ change ] } ] [ opening ] false
  reject (Just "b") Merkle.empty [ (replyHeader one) { changes = [ change ], finished = true } ] [ opening ] true

  -- An upload resolved by the first level still needs a verified response
  -- header. A failed inline save must suppress that response entirely.
  let leaves = [ change, change { id = "b" } ]
      two = build leaves
      request = inlineHeader two { children: [], leaves }
  reject Nothing one [ request ] [] true
  for_ [ [], [ finished ], [ replyHeader one ] ] \replies ->
    reject (Just "b") two replies [ More (Header 0 0 2) 0 ] false

verify :: Aff Unit
verify = do
  let row id = { id, host: "127.0.0.1", port: 7946, revision: 1.0, removed: false }
      newer id = (row id) { revision = 2.0 }
      long id = (row id) { host = "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff" }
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
  check (equal == [ More (Header 0 4 6) 0, Final (Header 0 0 0) 0 ])
    "Identical membership should finish with the response header"

  -- Five branch levels, with only the deepest leaf changed.
  for_ [ true, false ] \upload -> do
    frames <- exchange chain [ newer "aaaaaa" ] upload
    let expected = if upload then [ Final (Header 4 0 0) 0 ] else [ Final (Header 4 0 0) 1, ack ]
    check (frames == [ More (Header 0 4 6) 0 ] <> expected)
      "Expected inline leaves across all levels and acknowledgment after persistence"

  -- A long IPv6 address costs more than its leaf summary. Only the
  -- smaller IPv4 sibling should be inline, leaving one explicit update.
  mixed <- exchange (build [ row "a", row "b" ]) [ (long "b") { revision = 2.0 } ] true
  check (mixed == [ More (Header 0 0 1) 0, More (Header 0 0 0) 0, Final Plain 1, ack ])
    "Expected the larger IPv6 record to follow its summary"

  -- A tombstone wins a revision tie. A winning explicit change with an
  -- earlier ID must stay ahead of the inline winner in persistence order.
  let removed = (row "b") { host = "", port = 0, removed = true }
  both <- exchange (build [ row "a", row "b" ]) [ (long "a") { revision = 2.0 }, removed ] true
  check (both == mixed) "An inline tombstone was retransmitted with the explicit change"

  -- A complete window of 409 records leaves the B comparison for a
  -- second response. That proof acknowledges the inline B2, but the
  -- responder still needs confirmation for its earlier 409 records.
  let batch = map (row <<< append "a" <<< show) (Array.range 100 508)
      client = { tree: build [ row "b1", newer "b2" ], expected: batch }
      server = { tree: build (batch <> [ row "b1", row "b2" ]), expected: [ newer "b2" ] }
  for_ [ false, true ] \dropAck -> do
    consecutive <- exchangePeers client server dropAck
    check (consecutive ==
      [ More (Header 0 0 2) 0, More (Header 0 0 0) 409, Final (Comparison 1 0 0) 0, ack ])
      "Expected the final proof and an acknowledgment for the preceding batch"

  -- One changed leaf among 50,000 five-digit IDs. Both headers can
  -- speculate one full level. Only the differing path needs replies.
  let member i = row ("member-" <> String.takeRight 5 ("0000" <> show i))
      members = build (map member (Array.range 0 49999))
      start = [ More (Header 0 5 0) 0, More (Header 2 10 0) 0, More (Comparison 3 0 10) 0 ]
  for_ [ true, false ] \upload -> do
    repair <- exchange members [ newer "member-09999" ] upload
    let expected = if upload then [ Final (Comparison 1 0 0) 0 ] else [ Final (Comparison 1 0 0) 1, ack ]
    check (repair == start <> expected)
      "Expected ten candidates and a single winning record in four or five frames"

  -- The 23-byte inline Z and 8,169-byte speculative group fit together.
  -- Extending one summary by one byte must displace the complete group.
  for_ [ true, false ] \fits -> do
    let stem = String.fromCharArray (Array.replicate 80 'p')
        short = if fits then 24 else 23
        leaf i edge = long (stem <> String.singleton edge <> (if i < short then "" else "x"))
        leaves = Array.mapWithIndex leaf alphabet
        sub = build leaves
        old = Merkle.insert (row "z") sub
        initial = inlineHeader old { children: [ Merkle.summary sub ], leaves: [ row "z" ] }
        candidate = initial { expansion = { branches: [], speculative: [ branch sub ] } }
        update = (long (stem <> "b")) { revision = 2.0 }
    check (Wire.speculativeSize candidate == Just (if fits then 8192 else 8193)) "Incorrect boundary fixture size"
    encoded <- encode Wire.syncFrameCodec candidate
    check (toMaybe (Wire.syncFrameCodec.decode encoded) == (if fits then Just candidate else Nothing))
      "Incorrect combined receive budget for inline and speculative branches"
    frames <- exchange old [ update ] true
    check (Array.head frames == Just (More (Header 0 (if fits then 1 else 0) 1) 0))
      "Speculative depth did not respect the combined encoded budget"
    when fits do
      -- Both levels fit individually. Their combined size exceeds 8 KiB.
      nested <- exchange (Merkle.insert (row "p") old) [ update ] false
      check (Array.head nested == Just (More (Header 0 1 2) 0)) "Expected expansion to stop after one level"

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
    check (Array.head frames == Just (More (Header 0 0 0) 0)) "Expected no partial wide level"
    check (Array.elem (More (Comparison 6 0 0) 0) frames) "Expected a standalone comparison at the frame limit"

  -- The required group fits by itself but would overflow the response
  -- header when combined with the first level of 65 long prefixes.
  let large = do
        edge <- alphabet
        digit <- String.toCharArray "012345"
        let id = prefix <> "p" <> String.singleton edge <> String.singleton digit
        pure ((long id) { revision = 4294967294.0 })
  split <- exchange (build large) (map (\r -> r { revision = 4294967295.0 }) large) false
  check (split ==
    [ More (Header 0 0 0) 0, More (Header 0 0 0) 0, More (Comparison 65 0 0) 0
    , More (Comparison 65 0 0) 0, Final Plain 390, ack ])
    "Expected the wide proof and record batch to use separate frames"
