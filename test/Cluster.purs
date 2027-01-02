module Test.Cluster (verify) where

import Prelude

import Cluster (Reachability(..))
import Cluster as Cluster
import Cluster.Frame as Frame
import Cluster.Membership as Membership
import Cluster.Merkle as Merkle
import Cluster.Reconcile as Reconcile
import Cluster.Sync as Sync
import Cluster.Wire as Wire
import Control.Promise (Promise, fromAff)
import Data.Array as Array
import Data.Either (Either(..), isLeft)
import Data.Foldable (foldl, for_)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Data.Nullable (notNull, toMaybe)
import Data.Number as Number
import Data.String.CodeUnits as String
import Effect (Effect, foreachE)
import Effect.Aff (Aff, attempt, bracket)
import Effect.Class (liftEffect)
import Effect.Console (log)
import Effect.Exception (throw, try)
import Effect.Ref as Ref
import Proto.Encode as Encode
import Proto.Message (Message, encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes
import Test.Cluster.Direction as Direction
import Test.Cluster.Fingerprint as Fingerprint
import Test.Cluster.Gossip as Gossip
import Test.Cluster.Loopback as Loopback
import Test.Cluster.Pipeline as Pipeline
import Test.Cluster.RevisionSum as RevisionSumTest
import Test.Cluster.RootCheck as RootCheck
import Test.Cluster.Store (store)
import Test.Cluster.Tcp as Tcp

check :: Boolean -> String -> Effect Unit
check ok message = unless ok (throw message)

reject :: forall a. Effect a -> String -> Effect Unit
reject action label = do
  result <- try action
  check (isLeft result) label

fixture :: forall a. Eq a => Message a -> a -> Uint8Array -> Effect Unit
fixture codec value bytes = do
  check (toMaybe (codec.decode bytes) == Just value) "Could not read protoc fixture"
  encoded <- encode codec value
  check (encoded == bytes) "Encoded bytes differ from protoc"

wire :: Uint8Array -> Uint8Array -> Uint8Array -> Uint8Array -> Effect Unit
wire response branches heartbeat rootAck = do
  let a = { id: "a", host: "127.0.0.1", port: 7946, revision: 1.0, removed: false }
      b = { id: "b", host: "", port: 0, revision: 4294967295.0, removed: true }
      digest n = Bytes.fromArray (Array.replicate 32 n)
      level tree = { children: map Merkle.summary (Merkle.children tree), leaves: [] }
      syncHeader tree =
        { clusterId: "test", sender: "a", recipient: "b", root: Merkle.summary tree
        , firstLevel: level tree, nonce: ""
        }
      leaf = Merkle.insert a Merkle.empty
      request tree = Wire.emptyFrame { header = notNull (syncHeader tree) }
      reply = (request (Merkle.insert b leaf)) { changes = [ a, b ], finished = true }
      aa = a { id = "aa" }
      child = Merkle.insert aa leaf
      parent = Merkle.insert b child
      mixed = { children: [ Merkle.summary child ], leaves: [ b ] }
      speculative = [ { children: [], leaves: [ a, aa ] } ]
      comparison = Wire.emptyFrame { expansion = { branches: [ mixed ], speculative } }
  fixture Wire.syncFrameCodec reply response
  fixture Wire.syncFrameCodec comparison branches
  let preview = Wire.emptyFrame
        { header = notNull ((syncHeader parent) { firstLevel = mixed })
        , expansion = { branches: [], speculative }
        }
  previewBytes <- encode Wire.syncFrameCodec preview
  check (toMaybe (Wire.syncFrameCodec.decode previewBytes) == Just preview) "Lost the speculative header branches"
  check (Wire.speculativeSize preview == Wire.speculativeSize comparison)
    "Inline records in the first level and required branches must cost the same"

  -- An ID can end at the root or continue with any of 65 characters.
  let prefix = String.fromCharArray (Array.replicate 95 'p')
      alphabet = String.toCharArray "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_."
      addEdge tree c = Merkle.insert (b { id = prefix <> String.singleton c }) tree
      full = foldl addEdge (Merkle.insert (b { id = prefix }) Merkle.empty) alphabet
  fullBytes <- encode Wire.syncFrameCodec (request full)
  check (Array.length (Merkle.children full) == 66 && Bytes.length fullBytes <= Sync.maxPayload
    && toMaybe (Wire.syncFrameCodec.decode fullBytes) == Just (request full))
    "Maximum first level did not fit in a single TCP frame"

  -- All control fields have explicit presence, including empty vectors.
  let expansion = Bytes.fromArray [ 18, 2, 18, 0 ]
      noHints = Bytes.fromArray [ 42, 0 ]
      noTarget = Bytes.fromArray [ 48, 0 ]
      noBuckets = Bytes.fromArray [ 58, 0 ]
      ordinary = Bytes.fromArray [ 64, 0 ]
      suffix = Bytes.concatAll [ noBuckets, ordinary ]
      pending = Bytes.concatAll [ Bytes.fromArray [ 32, 0 ], noHints, noTarget, suffix ]
      done = Bytes.fromArray [ 32, 1 ]
      previous = Bytes.concatAll [ done, noHints, noTarget ]
      finished = Bytes.concatAll [ previous, suffix ]
      ack = Wire.emptyFrame { finished = true }
      malformed parts = check (toMaybe (Wire.syncFrameCodec.decode (Bytes.concatAll parts)) == Nothing)
        "Accepted a malformed sync frame"
  fixture Wire.syncFrameCodec ack (Bytes.concatAll [ expansion, finished ])
  for_ [ [ expansion, noHints, noTarget, suffix ], [ finished ], [ expansion, expansion, finished ]
       , [ expansion, done, finished ], [ expansion, Bytes.fromArray [ 32, 2 ], noHints, noTarget, suffix ]
       , [ expansion, done, suffix ], [ expansion, done, noHints, suffix ], [ expansion, done, noTarget, suffix ]
       , [ expansion, finished, noHints ], [ expansion, finished, noTarget ]
       , [ expansion, done, noHints, Bytes.fromArray [ 48 ], Encode.signedVarint32 (-1), suffix ]
       , [ expansion, done, Bytes.fromArray [ 42, 1, 0, 48, 1 ], suffix ]
       , [ expansion, previous ], [ expansion, previous, noBuckets ], [ expansion, previous, ordinary ]
       , [ expansion, finished, noBuckets ], [ expansion, finished, ordinary ]
       , [ expansion, previous, noBuckets, Bytes.fromArray [ 64, 2 ] ]
       , [ Bytes.fromArray [ 18, 0 ], finished ], [ Bytes.fromArray [ 18, 4, 18, 0, 18, 0 ], finished ]
       ] malformed
  -- Two 4 KiB sets of inline records fill the shared budget. Extending
  -- one field tag with a redundant varint byte must fail on the wire.
  let leafId c = String.fromCharArray (Array.replicate 51 'p') <> String.singleton c
      inline = { children: [], leaves: map (\c -> b { id = leafId c, revision = 1.0 }) (Array.take 64 alphabet) }
      nested tag body = Bytes.concatAll [ Bytes.fromArray [ tag ], Encode.bytes body ]
      pair left right = nested 18 (Bytes.concatAll [ nested 10 left, nested 10 right, Bytes.fromArray [ 18, 0 ] ])
      exact = Wire.emptyFrame { expansion = { branches: [ inline, inline ], speculative: [] } }
  body <- encode Wire.branchCodec inline
  check (Bytes.length body == 4096 && Wire.speculativeSize exact == Just 8192) "Incorrect inline fixture size"
  fixture Wire.syncFrameCodec exact (Bytes.concatAll [ pair body body, pending ])
  let padded = Bytes.concatAll [ Bytes.fromArray [ 138, 0 ], Bytes.slice body 1 (Bytes.length body) ]
  malformed [ pair padded body, pending ]
  -- Include the tag and variable-length prefix of nonempty routing fields.
  -- Test the decoder even without a header or inline records.
  let vector n = Bytes.fromArray (Array.replicate n 123)
      hinted = Wire.emptyFrame { hints = vector 8189 }
      mixedBudget = exact { expansion = { branches: [ inline ], speculative: [] }, hints = vector 4093 }
      buckets = vector 1280
      withBuckets = mixedBudget { buckets = buckets, hints = vector 2810 }
  check (Wire.vectorSize 127 == 129 && Wire.vectorSize 128 == 131
      && Wire.targetSize 127 == 2 && Wire.targetSize 128 == 3)
    "Incorrect routing varint size"
  check (Wire.bucketCount == 8 && Wire.bucketWidth == 160 && Wire.bucketSize == 1283)
    "Incorrect XOR bucket layout"
  for_ [ 1, 1279, 1281 ] \n -> malformed [ expansion, previous, nested 58 (vector n), ordinary ]
  for_ [ hinted, mixedBudget, withBuckets ] \frame -> do
    bytes <- encode Wire.syncFrameCodec frame
    check (Wire.speculativeSize frame == Just Wire.speculativeBudget
      && toMaybe (Wire.syncFrameCodec.decode bytes) == Just frame) "Rejected hints exactly at the shared limit"
    more <- encode Wire.syncFrameCodec (frame { hints = vector (Bytes.length frame.hints + 1) })
    malformed [ more ]
  targeted <- encode Wire.syncFrameCodec (exact { target = 1 })
  malformed [ targeted ]
  -- Exercise the raw speculative group check with only buckets beside it.
  -- 107 full rows, one short row and a three-byte branch wrapper cost 6909.
  let grouped n =
        let tail = b { id = String.fromCharArray (Array.replicate n 'z'), revision = 1.0 }
            group = inline { leaves = inline.leaves <> Array.take 43 inline.leaves <> [ tail ] }
        in Wire.emptyFrame { buckets = buckets, expansion = { branches: [], speculative: [ group ] } }
  atLimit <- encode Wire.syncFrameCodec (grouped 46)
  check (Wire.speculativeSize (grouped 46) == Just Wire.speculativeBudget
    && toMaybe (Wire.syncFrameCodec.decode atLimit) == Just (grouped 46)) "Rejected buckets at the shared limit"
  overLimit <- encode Wire.syncFrameCodec (grouped 47)
  malformed [ overLimit ]
  -- These short headers have a single-byte length. Both the empty
  -- first level and the empty nonce are mandatory.
  for_ [ Merkle.empty, leaf ] \tree -> do
    let value = request tree
    bytes <- encode Wire.syncFrameCodec value
    let firstLevel = Bytes.fromArray [ 42, 0 ]
        noNonce = Bytes.fromArray [ 50, 0 ]
        base = Bytes.slice bytes 2 (Bytes.length bytes - 4 - Bytes.length expansion - Bytes.length pending)
        header = nested 10
    check (bytes == Bytes.concatAll [ header (Bytes.concatAll [ base, firstLevel, noNonce ]), expansion, pending ]
      && toMaybe (Wire.syncFrameCodec.decode bytes) == Just value)
      "Incorrect sync header field presence"
    for_ [ [ noNonce ], [ firstLevel ], [ firstLevel, noNonce, noNonce ] ] \fields ->
      malformed [ header (Bytes.concatAll (Array.cons base fields)), expansion, pending ]
  let probe = { clusterId: "test", sender: "a", recipient: "b", nonce: "00000000-0000-4000-8000-000000000001"
              , kind: Wire.Probe, changes: [ b ] }
      sum = { high: 2097152.0, low: 4294967295.0 }
      fingerprint = Bytes.fromArray (Array.range 48 57 <> Array.range 97 118)
      scheduled = Wire.Check { digest: digest 65, sum, fingerprint }
      checked reverse = Wire.Checked { digest: digest 65, sum, reverse }
  fixture Wire.heartbeatCodec (probe { kind = scheduled }) heartbeat
  fixture Wire.heartbeatCodec
    (probe { sender = "b", recipient = "a", kind = checked true, changes = [ a ] }) rootAck
  for_ [ Wire.Probe, Wire.Ack, checked false ] \kind -> do
    let msg = probe { kind = kind, changes = [] }
    bytes <- encode Wire.heartbeatCodec msg
    check (toMaybe (Wire.heartbeatCodec.decode bytes) == Just msg) "Lost a heartbeat kind"
  -- A malformed check must be rejected before any gossip can be applied.
  plain <- encode Wire.heartbeatCodec probe
  let partial = Bytes.slice plain 0 (Bytes.length plain - 2)
      invalid fields = check (toMaybe (Wire.heartbeatCodec.decode (Bytes.concatAll (Array.cons partial fields))) == Nothing)
        "Accepted a malformed heartbeat"
      rootDigest = nested 10 (digest 65)
      words = nested 18 <<< Bytes.fromArray
      bothWords = words [ 8, 0, 16, 0 ]
      fingerprintField = nested 26 fingerprint
      direct = Bytes.fromArray [ 24, 0 ]
  fixture Wire.heartbeatCodec probe (Bytes.concatAll [ partial, Bytes.fromArray [ 66, 0 ] ])
  invalid []
  for_ [ [ 66, 0, 74, 0 ], [ 34, 0, 66, 0 ], [ 48, 0 ], [ 58, 0 ] ] \raw ->
    invalid [ Bytes.fromArray raw ]
  for_ [ [ 8, 0 ], [ 16, 0 ], [ 8, 0, 16, 0, 8, 1 ], [ 8, 0, 16, 0, 16, 1 ]
       , [ 8, 0, 16, 128, 128, 128, 128, 16 ] ] \raw ->
    invalid [ nested 50 (Bytes.concatAll [ rootDigest, words raw, fingerprintField ]) ]
  for_ [ [], [ fingerprintField, fingerprintField ], [ nested 26 (vector 0) ], [ nested 26 (vector 31) ]
       , [ nested 26 (vector 33) ] ] \fields ->
    invalid [ nested 50 (Bytes.concatAll ([ rootDigest, bothWords ] <> fields)) ]
  for_ [ [ rootDigest, bothWords ], [ rootDigest, direct ]
       , [ rootDigest, bothWords, direct, direct ]
       , [ rootDigest, bothWords, Bytes.fromArray [ 24, 2 ] ] ] \fields ->
    invalid [ nested 58 (Bytes.concatAll fields) ]
  for_ [ [ a, a ], [ a { revision = 0.0 } ], [ a { host = "" } ], [ a { port = 0 } ]
       , [ b { host = a.host } ], [ b { port = 1 } ] ] \bad ->
    check (Membership.fromChanges bad == Nothing) "Invalid membership accepted"
  let endpoint = { host: a.host, port: a.port }
  check (isLeft (Membership.change b.id (Just endpoint) (Map.singleton b.id b))) "Revision wrapped"
  let expanded = endpoint { host = "0:0:0:0:0:0:0:1" }
      local = a { host = "::1" }
      table = Map.singleton a.id local
      joinExpanded = Membership.change a.id (Just expanded)
  check (joinExpanded Map.empty == Right { table, changes: [ local ] }) "Joined a noncanonical address"
  check (joinExpanded table == Right { table, changes: [] }) "Equivalent IPv6 join advanced the revision"
  check (Membership.fromChanges [ a { host = expanded.host } ] == Just table)
    "Gossip retained a noncanonical address"

framing :: Effect Unit
framing = do
  let payload = Bytes.fromArray (Array.replicate Sync.maxPayload 123)
      extra = Bytes.fromArray [ 1 ]
  reject (Frame.encode (Bytes.fromArray [])) "Empty TCP frame sent"
  reject (Frame.encode (Bytes.concatAll [ payload, extra ])) "Oversized frame sent"
  full <- Frame.encode payload
  limit <- Frame.size (Bytes.slice full 0 4)
  check (limit == Sync.maxPayload) "Incorrect TCP frame length"
  reject (Frame.size (Bytes.fromArray [ 0, 0, 0, 0 ])) "Accepted a zero-length frame"
  reject (Frame.size (Bytes.slice full 0 3)) "Accepted truncated frame length"
  reject (Frame.size (Bytes.fromArray [ 0, 1, 0, 1 ])) "Accepted oversized frame"
  reject (Frame.size (Bytes.fromArray [ 255, 255, 255, 255 ])) "Frame length overflow"

merkle :: Effect Unit
merkle = do
  let active id = { id, host: "127.0.0.1", port: 7946, revision: 1.0, removed: false }
      ids = map (\n -> String.fromCharArray (Array.replicate n 'a')) (Array.range 1 96)
      entries = map active (ids <> [ "a-b", "a.", "aZ", "aa0", "aaa_", "ab" ])
      build = foldl (flip Merkle.insert) Merkle.empty
      tree = build entries
      root = Merkle.summary tree
      parts = map Merkle.summary (Merkle.children tree)
      different row = Merkle.summary (Merkle.insert row tree) /= root
      one = active "a"
  check (root == Merkle.summary (build (Array.reverse entries))) "Insertion order changed the root"
  check (Merkle.finish (foldl Merkle.appendEntry Merkle.start (Array.sortWith _.id entries)) == root)
    "Streaming and incremental Merkle roots differ"
  check (Merkle.verify root parts && not (Merkle.verify root (Array.reverse parts)))
    "Invalid Merkle branch ordering"
  check (not (Merkle.verify root (Array.drop 1 parts))) "Accepted an incomplete Merkle branch"
  for_ [ one { port = 7947 }, one { host = "::1" }, one { revision = 4294967295.0 }
       , one { host = "", port = 0, removed = true }, active "abZ" ] \row ->
    check (different row) "Merkle root missed a change"
  check (Merkle.summary tree == root) "Changed a frozen Merkle view"

-- The incremental buckets must match a fresh stream of the final table
-- after same-slot replacements, removals and a rejoin in another slot.
reconciliation :: Effect Unit
reconciliation = do
  let a = { id: "a", host: "127.0.0.1", port: 7946, revision: 1.0, removed: false }
      b = a { id = "b", revision = 2147483648.0 }
      c = a { id = String.fromCharArray (Array.replicate 96 'c')
            , host = "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", port = 65535, revision = 4294967295.0 }
      moved = a { port = 8000, revision = 9.0 }
      removed = b { host = "", port = 0, revision = 2147483649.0, removed = true }
      rejoined = b { revision = 2147483650.0 }
      before = foldl (flip Reconcile.insert) Reconcile.empty [ a, b ]
      replace index rows =
        let incoming = foldl (\table row -> Map.insert row.id row table) Map.empty rows
        in Reconcile.update (Membership.merge index.table incoming) index
      after = replace (replace before [ c, moved, removed ]) [ rejoined, a ]
      loaded = Array.foldRecM (\index row -> _.index <$> Reconcile.restore row index)
        Reconcile.empty [ rejoined, moved, c ]
      buckets = Reconcile.offer Wire.bucketSize
  check (Bytes.length (buckets after) == 1280 && map buckets loaded == Just (buckets after))
    "Incremental XOR buckets differ from restored membership"
  check (Bytes.length (Reconcile.offer (Wire.bucketSize - 1) after) == 0)
    "Sent a partial set of XOR buckets"
  check (buckets before == buckets (foldl (flip Reconcile.insert) Reconcile.empty [ b, a ]))
    "Updating an index changed an earlier view"

convergence :: Effect Unit
convergence = do
  let a = { id: "a", host: "127.0.0.1", port: 7946, revision: 1.0, removed: false }
      old = Map.singleton a.id a
      moved = Map.singleton a.id (a { revision = 2.0, port = 8000 })
      deleted = Map.singleton a.id (a { revision = 2.0, host = "", port = 0, removed = true })
      rejoined = Map.singleton a.id (a { revision = 3.0 })
      b = a { id = "b", port = 8001 }
      other = Map.singleton b.id b
      views = [ Map.empty, old, Map.union old other, moved, deleted, rejoined, other
              , Map.singleton a.id (a { revision = 2.0, port = 8002 })
              , Map.singleton a.id (a { revision = 2.0, host = "127.0.0.2" }) ]
      merge x y = (Membership.merge x y).table
  check (merge deleted moved == deleted) "A concurrent endpoint change defeated removal"
  check (merge old deleted == deleted && merge deleted rejoined == rejoined) "Stale state won"
  check ((Membership.merge deleted (Map.union moved other)).changes == [ b ])
    "A losing change entered the retransmission queue"
  for_ views \x -> do
    check (Membership.merge x x == { table: x, changes: [] }) "Repeated gossip produced changes"
    for_ views \y -> do
      check (merge x y == merge y x) "Membership depends on arrival order"
      for_ views \z ->
        check (merge (merge x y) z == merge x (merge y z)) "Membership depends on delivery order"

persistence :: Aff Unit
persistence = do
  { storage, rows, writes } <- liftEffect (store [])
  let a = { id: "a", host: "127.0.0.1", port: 8000 }
      b = { id: "b", host: "127.0.0.1", port: 8001 }
      active node = { id: node.id, host: node.host, port: node.port, revision: 1.0, removed: false }
      removed = { id: a.id, host: "", port: 0, revision: 2.0, removed: true }
      config = { clusterId: "test", nodeId: "a", host: a.host, port: 0, seeds: [ b ], storage }
      withNode opts use = bracket (Cluster.open opts) (liftEffect <<< Cluster.close) (liftEffect <<< use)
      rejectOpen opts label = do
        result <- attempt (withNode opts (const (pure unit)))
        liftEffect $ check (isLeft result) label
      loading load = config { storage = storage { load = load } }
      loadOne entry = loading (\emit -> emit entry)
  rejectOpen (config { seeds = [ b, b ] }) "Duplicate seed IDs"
  rejectOpen (loading (\emit -> emit (active a) *> throw "unavailable")) "Opened after a partial read"
  for_ [ [ active a, active a ], [ active a, active b, removed ], [ removed { port = 1 } ]
       , [ active a, (active b) { host = "" } ], [ (active b) { id = "" } ] ] \bad -> do
    continued <- liftEffect (Ref.new false)
    let load emit = foreachE bad emit *> Ref.write true continued
    rejectOpen (loading load) "Invalid or duplicate record loaded"
    more <- liftEffect (Ref.read continued)
    liftEffect $ check (not more) "Kept reading after an invalid record"
  for_ [ -1.0, 0.0, 1.5, 4294967296.0, Number.nan, Number.infinity ] \revision ->
    rejectOpen (loadOne (removed { revision = revision })) "Invalid stored revision loaded"
  withNode (loadOne (removed { revision = 4294967295.0 })) \cluster ->
    reject (Cluster.join cluster a) "Rejoin wrapped an exhausted revision"
  withNode (loadOne ((active b) { host = "0:0:0:0:0:0:0:1" })) \cluster -> do
    members <- Cluster.members cluster
    check (members == [ { id: b.id, host: "::1", port: b.port, reachability: Unknown } ])
      "Loaded an unnormalized endpoint"
  withNode config \cluster -> do
    for_ [ "", "localhost", "0.0.0.0", "::", "0:0:0:0:0:0:0:0", "https://a/" ] \host ->
      reject (Cluster.join cluster (a { host = host })) "Accepted an invalid peer host"
    for_ [ -1, 0, 65536 ] \port ->
      reject (Cluster.join cluster (a { port = port })) "Accepted an invalid peer port"
    check (Membership.sameHost "::1" "0:0:0:0:0:0:0:1") "Equivalent IPv6 addresses differ"
    reject (Cluster.remove cluster "") "Removed an empty ID"
    Cluster.join cluster b
    Cluster.join cluster a
    Cluster.join cluster a
    Cluster.remove cluster a.id
    Cluster.remove cluster a.id
    batches <- writes
    check (batches == [ [ active b ], [ active a ], [ removed ] ]) "Unexpected admin writes"
  withNode config \restored -> do
    members <- Cluster.members restored
    check (members == [ { id: b.id, host: b.host, port: b.port, reachability: Unknown } ])
      "Incorrect restored membership"
    previous <- writes
    check (Array.length previous == 3) "Opening rewrote stored records"
    Cluster.join restored a
    stored <- rows
    let expected = Map.insert a.id ((active a) { revision = 3.0 }) (Map.singleton b.id (active b))
    check (stored == expected)
      "Rejoin lost a removal revision or overwrote an unrelated record"
  let failed = storage { save = \_ -> throw "disk full" }
  withNode (config { storage = failed }) \blocked -> do
    before <- Cluster.members blocked
    reject (Cluster.remove blocked b.id) "Failed write reported success"
    after <- Cluster.members blocked
    check (before == after) "Published a change after failed persistence"

verify :: Uint8Array -> Uint8Array -> Uint8Array -> Uint8Array -> Effect (Promise Unit)
verify response branches heartbeat rootAck = fromAff do
  liftEffect do
    wire response branches heartbeat rootAck
    framing
    merkle
    RevisionSumTest.verify
    reconciliation
    convergence
    Gossip.verify
  persistence
  Tcp.verify
  Pipeline.verify
  RootCheck.verify
  Fingerprint.verify
  Direction.verify
  Loopback.verify
  liftEffect $ log "Cluster passed Protobuf, convergence, persistence, UDP gossip and Merkle TCP checks"
