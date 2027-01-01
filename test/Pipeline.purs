module Test.Cluster.Pipeline (verify) where

import Prelude

import Cluster.Membership (Change)
import Cluster.Merkle as Merkle
import Cluster.Reconcile as Reconcile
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
import Test.Cluster.Index (indexTree)
import Test.Cluster.Loopback (check)

-- Required branches, speculative branches, and total inline records.
data Proof = Header Int Int Int | Comparison Int Int Int | Plain
data Frame = More Proof Int | Final Proof Int

derive instance Eq Proof
derive instance Eq Frame

ack :: Frame
ack = Final Plain 0

type Observation = { frame :: Frame, wire :: Wire.SyncFrame }

describe :: Uint8Array -> Aff Observation
describe bytes = do
  check (Bytes.length bytes <= Sync.maxPayload) "Pipelined frame exceeded 64 KiB"
  case toMaybe (Wire.syncFrameCodec.decode bytes) of
    Nothing -> throwError (error "Unrecognized pipeline frame")
    Just wire@{ header, expansion, changes, finished } -> do
      check (maybe false (_ <= 8192) (Wire.speculativeSize wire)) "Speculation exceeded 8 KiB"
      let required = Array.length expansion.branches
          extra = Array.length expansion.speculative
          inline = foldl (\n b -> n + Array.length b.leaves) 0 (expansion.branches <> expansion.speculative)
          proof = case toMaybe header of
            Just h -> Header required extra (inline + Array.length h.firstLevel.leaves)
            Nothing | required == 0 && extra == 0 -> Plain
            Nothing -> Comparison required extra inline
      pure { frame: (if finished then Final else More) proof (Array.length changes), wire }

build :: Array Change -> Merkle.Tree
build = foldl (flip Merkle.insert) Merkle.empty

type Side = { view :: Reconcile.Index, expected :: Array Change }

exchangeOn :: Sync.Channel -> Sync.Session -> Maybe String -> Sync.Apply -> Aff Unit
exchangeOn channel session (Just peer) apply = Sync.initiate channel session peer "" apply
exchangeOn channel session Nothing apply = do
  incoming <- Sync.accept channel session
  check (incoming.ticket == "") "Unexpected reverse exchange"
  incoming.run apply

data Scenario = Normal | DropAck | FailSave | StaleHints Uint8Array | StaleBuckets Uint8Array

packet :: Array Observation -> Int -> Aff Wire.SyncFrame
packet frames i = maybe (throwError (error "Missing pipeline frame")) (pure <<< _.wire) (Array.index frames i)

-- Two single-slot channels exercise backpressure and reveal mismatched
-- send/receive decisions. The final proof itself can acknowledge a save.
exchangePeers :: Side -> Side -> Scenario -> Aff (Array Observation)
exchangePeers client server scenario = do
  requests <- AVar.empty
  responses <- AVar.empty
  frames <- liftEffect (Ref.new [])
  let disconnected = "Dropped persistence acknowledgment"
      unavailable = "Storage unavailable"
      peer nodeId remote inbox outbox { view, expected } = do
        applied <- liftEffect (Ref.new [])
        let verifySaves = do
              saved <- liftEffect (Ref.read applied)
              check (saved == expected) "Unexpected or uncommitted records in pipelined repair"
            send bytes = do
              observation@{ frame, wire } <- describe bytes
              case frame of
                Final _ 0 -> verifySaves
                _ -> pure unit
              liftEffect (Ref.modify_ (flip Array.snoc observation) frames)
              payload <- case scenario of
                DropAck | frame == ack || (wire.reconciled && Array.null wire.changes) -> pure Nothing
                StaleHints hints | Bytes.length wire.hints > 0 ->
                  Just <$> encode Wire.syncFrameCodec (wire { hints = hints })
                StaleBuckets buckets | Bytes.length wire.buckets > 0 ->
                  Just <$> encode Wire.syncFrameCodec (wire { buckets = buckets })
                _ -> pure (Just bytes)
              AVar.put payload outbox
            receive = AVar.take inbox >>= maybe (throwError (error disconnected)) pure
            session = { local: { clusterId: "test", nodeId }, current: pure view }
            accept rows = case scenario of
              FailSave -> throw unavailable
              _ -> Ref.modify_ (_ <> Array.fromFoldable rows) applied
        exchangeOn { send, receive, checkEnd: pure unit } session remote accept
        verifySaves
      both = parSequence_
        [ peer "a" (Just "b") responses requests client
        , peer "b" Nothing requests responses server
        ]
  result <- parOneOf
    [ attempt both, delay (Milliseconds 5000.0) $> Left (error "Pipelined exchange stalled") ]
  let failed reason = check (either ((_ == reason) <<< message) (const false) result)
        ("Missing expected pipeline failure " <> reason)
  case scenario of
    DropAck -> failed disconnected
    FailSave -> failed unavailable
    _ -> either throwError pure result
  liftEffect (Ref.read frames)

exchange :: Merkle.Tree -> Array Change -> Boolean -> Aff (Array Frame)
exchange before changes upload =
  let original = indexTree before
      sender = { view: foldl (flip Reconcile.insert) original changes, expected: [] }
      recipient = { view: original, expected: Array.sortWith _.id changes }
      run = if upload then exchangePeers sender recipient else exchangePeers recipient sender
  in map _.frame <$> run Normal

branch :: Merkle.Tree -> Wire.Branch
branch tree = { children: map Merkle.summary (Merkle.children tree), leaves: [] }

replyHeader :: Merkle.Tree -> Wire.SyncFrame
replyHeader tree = inlineHeader tree (branch tree)

inlineHeader :: Merkle.Tree -> Wire.Branch -> Wire.SyncFrame
inlineHeader tree firstLevel = Wire.emptyFrame
  { header = notNull { clusterId: "test", sender: "b", recipient: "a", root: Merkle.summary tree, firstLevel, ticket: "" } }

-- Reject invalid headers before replying or applying any record.
rejectHeader :: Merkle.Tree -> Merkle.Tree -> Maybe String -> Wire.SyncBranches -> Aff Unit
rejectHeader local remote target expansion = do
  let finished = target /= Nothing && Merkle.summary local == Merkle.summary remote
  rejectFrame (indexTree local) target ((replyHeader remote) { expansion = expansion, finished = finished })

rejectFrame :: Reconcile.Index -> Maybe String -> Wire.SyncFrame -> Aff Unit
rejectFrame local target frame = do
  bytes <- encode Wire.syncFrameCodec frame
  writes <- liftEffect (Ref.new 0)
  let sent = Ref.modify_ (_ + 1) writes
      session = { local: { clusterId: "test", nodeId: "a" }, current: pure local }
      channel = { send: const (liftEffect sent), receive: pure bytes, checkEnd: pure unit }
  result <- attempt (exchangeOn channel session target (const sent))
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
        let session = { local: { clusterId: "test", nodeId: "a" }, current: pure (indexTree local) }
            send bytes = do
              { frame } <- describe bytes
              liftEffect (Ref.modify_ (flip Array.snoc frame) sent)
            receive = do
              index <- liftEffect (Ref.modify (_ + 1) reads)
              maybe (throwError (error "Disconnected")) (encode Wire.syncFrameCodec)
                (Array.index replies (index - 1))
            failSave _ = Ref.write true attempted *> throw "Storage unavailable"
        result <- attempt (exchangeOn { send, receive, checkEnd: pure unit } session target failSave)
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

-- A single replacement among 50,000 records can be recovered from the
-- opening. The reply must commit to the entire winning tree in either direction.
xorRepair :: Reconcile.Index -> Change -> Aff Unit
xorRepair members change = do
  let current = Reconcile.insert change members
      source = { view: current, expected: [] }
      receiver = { view: members, expected: [ change ] }
      opening = More (Header 0 5 0) 0
      upload = [ opening, Final (Header 0 0 0) 0 ]
      download = [ opening, Final (Header 0 0 0) 1, ack ]
  sent <- exchangePeers source receiver Normal
  received <- exchangePeers receiver source Normal
  check (map _.frame sent == upload && map _.frame received == download)
    "Expected two upload frames and three download frames with XOR reconciliation"
  for_ [ sent, received ] \frames -> do
    request <- packet frames 0
    reply <- packet frames 1
    check (Bytes.length request.buckets == 1280 && Bytes.length request.hints == 1050
      && Wire.speculativeSize request == Just 5051 && not request.reconciled)
      "The opening must charge both the XOR buckets and the Merkle hints"
    check (reply.reconciled && reply.header == (replyHeader current.tree).header
      && Bytes.length reply.buckets == 0 && reply.target == 0)
      "The XOR reply did not confirm the winning root"

  -- Failed persistence suppresses the response or standalone acknowledgment.
  -- Losing either acknowledgment must fail the sender's exchange.
  failedUpload <- exchangePeers source receiver FailSave
  failedDownload <- exchangePeers receiver source FailSave
  check (map _.frame failedUpload == [ opening ] && map _.frame failedDownload == Array.take 2 download)
    "Acknowledged an XOR update before persistence"
  void (exchangePeers source receiver DropAck)
  void (exchangePeers receiver source DropAck)

  confirmed <- packet sent 1
  update <- packet received 1
  let other = change { port = change.port + 1 }
  rejectFrame current (Just "b") (confirmed { header = (replyHeader members.tree).header })
  rejectFrame (Reconcile.insert change Reconcile.empty) (Just "b")
    ((replyHeader (build [ change ])) { finished = true, reconciled = true })
  rejectFrame current (Just "b")
    (update { header = (replyHeader members.tree).header, changes = [ change { revision = 1.0 } ] })
  for_ [ update { finished = false }, update { changes = [] }, update { changes = [ other ] }
       , update { buckets = Reconcile.offer Wire.bucketSize members }
       , update { changes = [ change, change ] }, update { expansion = { branches: [ branch current.tree ], speculative: [] } }
       ] (rejectFrame members (Just "b"))

  -- Supply valid buckets for the same ID and revision but a different
  -- endpoint. Only the real update reproduces the advertised SHA-256 root.
  request <- packet sent 0
  let different = source { view = Reconcile.insert other members }
  fallback <- exchangePeers different (receiver { expected = [ other ] }) (StaleBuckets request.buckets)
  ordinary <- packet fallback 1
  check (not ordinary.reconciled && ordinary.target == 10)
    "A candidate with the wrong endpoint bypassed full-root verification"

  -- A nonzero padding byte in the new record's bucket must invalidate
  -- the candidate even when its decoded payload matches the root.
  let pos = 3 * Wire.bucketWidth - 1
      corrupt = Bytes.concatAll
        [ Bytes.slice request.buckets 0 pos, Bytes.fromArray [ 1 ]
        , Bytes.slice request.buckets (pos + 1) (Bytes.length request.buckets) ]
  padded <- exchangePeers source receiver (StaleBuckets corrupt)
  retried <- packet padded 1
  check (not retried.reconciled) "Accepted a noncanonical XOR record"

  -- A removal at the maximum unsigned revision also occupies a different bucket.
  let removed = change { host = "", port = 0, removed = true, revision = 4294967295.0 }
  deletion <- exchangePeers (source { view = Reconcile.insert removed members })
    (receiver { expected = [ removed ] }) Normal
  check (map _.frame deletion == upload) "XOR reconciliation lost a maximum-revision tombstone"

  -- Test a missing terminal edge, a branch that collapses to a leaf,
  -- and a branch that collapses back to the original root.
  for_ [ "member-09", "member-09999x", "other" ] \id -> do
    let added = change { id = id, revision = 1.0 }
        present = { view: Reconcile.insert added members, expected: [] }
        absent = { view: members, expected: [ added ] }
    for_ [ true, false ] \push -> do
      result <- if push then exchangePeers present absent Normal else exchangePeers absent present Normal
      response <- packet result 1
      check (response.reconciled && Array.length result == (if push then 2 else 3))
        "Expected a full-root verified repair of a missing member"

-- Revisions 1 and 9 share a bucket. The ordinary comparison still uses
-- the opening's 500 hints to find the tenth child of member-09.
hintedRepair :: Reconcile.Index -> Change -> Change -> Aff Unit
hintedRepair members first last = do
  let current = Reconcile.insert last members
      source = { view: current, expected: [] }
      receiver = { view: members, expected: [ last ] }
      headers = [ More (Header 0 5 0) 0, More (Header 2 11 100) 0 ]
      upload = headers <> [ Final (Comparison 3 0 0) 1 ]
      download = headers <> [ Final (Comparison 3 0 0) 0 ]
  sent <- exchangePeers source receiver Normal
  received <- exchangePeers receiver source Normal
  check (map _.frame sent == upload <> [ ack ] && map _.frame received == download)
    "Expected four upload frames and three download frames with targeted inline leaves"
  for_ [ sent, received ] \frames -> do
    opening <- packet frames 0
    response <- packet frames 1
    check (Bytes.length opening.buckets == 1280 && Bytes.length opening.hints == 1050
      && not response.reconciled && response.target == 10)
      "Expected a compact frontier and a proof for member-099"

  -- The final download proof doubles as the persistence acknowledgment.
  -- A failed save must suppress either form of acknowledgment.
  failedDownload <- exchangePeers receiver source FailSave
  failedUpload <- exchangePeers source receiver FailSave
  check (map _.frame failedDownload == headers && map _.frame failedUpload == upload)
    "Acknowledged a targeted repair before persistence"

  -- Replay a genuine targeted reply with its parent changed, its proof
  -- omitted, or its winning leaf modified. All must fail before saving.
  reply <- packet received 1
  let alter row = if row == last then row { revision = 3.0 } else row
      changed = map (\b -> b { leaves = map alter b.leaves }) reply.expansion.speculative
      withProof proof = reply { expansion = reply.expansion { speculative = proof } }
  for_ [ reply { target = 1 }, reply { target = 11 }, withProof [], withProof changed ]
    (rejectFrame members (Just "b"))

  -- Replay hints that already include the last change. Even if every
  -- hint matches, the differing parent still needs a full comparison.
  opening <- packet sent 0
  matching <- exchangePeers receiver source (StaleHints opening.hints)
  fallback <- packet matching 1
  check (fallback.target == 0) "Expected ordinary expansion for matching hints"

  -- With two changes, the stale hints predict only the first. Both
  -- changes must still be verified and saved in order.
  let behind = { view: members, expected: [ first, last ] }
      ahead = { view: Reconcile.insert first current, expected: [] }
  stale <- exchangePeers behind ahead (StaleHints opening.hints)
  targeted <- packet stale 1
  check (targeted.target == 1) "Expected the stale hint to select only member-090"
  multiple <- exchangePeers behind ahead Normal
  untargeted <- packet multiple 1
  check (untargeted.target == 0) "Expected ordinary expansion for multiple differing children"

  -- An ID ending at the hinted parent uses the first edge. It gets a
  -- hint, but the response still numbers only the ten internal children.
  let terminal = first { id = "member-09" }
      extend side = side { view = Reconcile.insert terminal side.view }
  mixed <- exchangePeers (extend receiver) (extend source) Normal
  mixedOpening <- packet mixed 0
  mixedResponse <- packet mixed 1
  check (Bytes.length mixedOpening.hints == 1052 && mixedResponse.target == 10)
    "A terminal edge shifted the target away from the changed branch"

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
      client = { view: indexTree (build [ row "b1", newer "b2" ]), expected: batch }
      server = { view: indexTree (build (batch <> [ row "b1", row "b2" ])), expected: [ newer "b2" ] }
  for_ [ Normal, DropAck ] \scenario -> do
    consecutive <- exchangePeers client server scenario
    check (map _.frame consecutive ==
      [ More (Header 0 0 2) 0, More (Header 0 0 0) 409, Final (Comparison 1 0 0) 0, ack ])
      "Expected the final proof and an acknowledgment for the preceding batch"

  let member i = row ("member-" <> String.takeRight 5 ("0000" <> show i))
      members = foldl (flip Reconcile.insert) Reconcile.empty (map member (Array.range 0 49999))
      changed = newer "member-09999"
  xorRepair members changed
  hintedRepair members (newer "member-09000") (changed { revision = 9.0 })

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
