module Test.Cluster (verify) where

import Prelude

import Cluster (Reachability(..))
import Cluster as Cluster
import Cluster.Frame as Frame
import Cluster.Membership as Membership
import Cluster.Sync as Sync
import Cluster.Wire as Wire
import Control.Promise (Promise, fromAff)
import Data.Array as Array
import Data.Either (Either(..), isLeft)
import Data.Foldable (for_)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Data.Nullable (notNull, null, toMaybe)
import Data.Number as Number
import Data.String.CodeUnits as String
import Effect (Effect, foreachE)
import Effect.Aff (Aff, attempt, bracket)
import Effect.Class (liftEffect)
import Effect.Console (log)
import Effect.Exception (throw, try)
import Effect.Ref as Ref
import Proto.Message (Message, encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes
import Test.Cluster.Gossip as Gossip
import Test.Cluster.Loopback as Loopback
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

wire :: Uint8Array -> Uint8Array -> Uint8Array -> Effect Unit
wire header batch heartbeat = do
  let a = { id: "a", host: "127.0.0.1", port: 7946, revision: 1.0, removed: false }
      b = { id: "b", host: "", port: 0, revision: 4294967295.0, removed: true }
  fixture Wire.syncHeaderCodec
    { clusterId: "test", sender: "a", recipient: "b"
    , watermark: { generation: "00000000-0000-4000-8000-000000000001", sequence: 4294967296.0 }
    , received: notNull { generation: "00000000-0000-4000-8000-000000000002", sequence: 42.0 }
    } header
  fixture Wire.syncBatchCodec { changes: [ a, b ] } batch
  fixture Wire.heartbeatCodec
    { clusterId: "test", sender: "a", recipient: "b", nonce: "00000000-0000-4000-8000-000000000001"
    , ack: false, changes: [ b ]
    } heartbeat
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
  reject (Frame.encode (Just (Bytes.fromArray []))) "Empty payload used as a record"
  reject (Frame.encode (Just (Bytes.concatAll [ payload, extra ]))) "Oversized frame sent"
  full <- Frame.encode (Just payload)
  end <- Frame.encode Nothing
  frames <- Ref.new 0
  complete <- Ref.new false
  let accept bytes = do
        check (bytes == payload) "Damaged maximum-size payload"
        Ref.modify_ (_ + 1) frames
  receive <- Frame.reader accept (Ref.write true complete)
  receive (Bytes.slice full 0 3)
  receive (Bytes.slice full 3 8)
  receive (Bytes.concatAll [ Bytes.slice full 8 (Bytes.length full), end ])
  count <- Ref.read frames
  done <- Ref.read complete
  check (count == 1 && done) "Missing frame at the size boundary"
  reject (receive extra) "Accepted data after stream end"
  Ref.write false complete
  invalid <- Frame.reader accept (Ref.write true complete)
  reject (invalid (Bytes.concatAll [ end, extra ])) "Accepted trailing bytes"
  committed <- Ref.read complete
  check (not committed) "Committed before rejecting trailing bytes"

stream :: Effect Unit
stream = do
  let generation = "00000000-0000-4000-8000-000000000001"
      header = { clusterId: "test", sender: "a", recipient: "b", watermark: { generation, sequence: 0.0 }, received: null }
      local = { clusterId: "test", nodeId: "b" }
      begin peer = pure (check (peer == header) "Unexpected peer header")
      sink = Sync.incoming local (Just "a") begin
      unexpected _ _ = throw "Unexpected sync batch"
      prefix = String.fromCharArray (Array.replicate 93 'x')
      entry i =
        { id: prefix <> show i, host: "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"
        , port: 65535, revision: 4294967295.0, removed: false
        }
      pull source = source >>= case _ of
        Nothing -> throw "Premature end of sync"
        Just bytes -> do
          check (between 1 Sync.maxPayload (Bytes.length bytes)) "Unbounded sync payload"
          pure bytes
  first <- encode Wire.syncHeaderCodec header
  empty <- Sync.outgoing (Sync.initial generation Map.empty) header
  end <- empty
  check (end == Nothing) "Empty membership produced a batch"
  receiver <- sink unexpected
  reject receiver.finish "Accepted stream without a header"
  wrong <- Sync.incoming local (Just "other") begin unexpected
  reject (wrong.accept first) "Accepted an unexpected sync sender"
  receiver.accept first
  receiver.finish
  duplicate <- sink (\_ _ -> pure unit)
  duplicate.accept first
  repeated <- encode Wire.syncBatchCodec { changes: [ entry 100 ] }
  duplicate.accept repeated
  reject (duplicate.accept repeated) "Lost track of a duplicate ID across batches"
  case Membership.fromChanges (map entry (Array.range 100 599)) of
    Nothing -> throw "Invalid sync fixture"
    Just table -> do
      source <- Sync.outgoing (Sync.initial generation table) header
      received <- Ref.new Map.empty
      target <- sink \_ batch -> Ref.modify_ (Map.union batch) received
      target.accept first
      pull source >>= target.accept
      partial <- Ref.read received
      check (between 1 499 (Map.size partial)) "First batch was not applied immediately"
      pull source >>= target.accept
      result <- Ref.read received
      done <- source
      check (done == Nothing && result == table) "Missing records before the end marker"
      target.finish

-- Inbound and outbound connections to a peer can finish in either order.
cursors :: Effect Unit
cursors = do
  let generation = "00000000-0000-4000-8000-000000000001"
      other = "00000000-0000-4000-8000-000000000002"
      next = "00000000-0000-4000-8000-000000000003"
      local = { clusterId: "test", nodeId: "a" }
      remote watermark = { clusterId: "test", sender: "b", recipient: "a", watermark, received: null }
      initial = Sync.initial generation Map.empty
  context <- Sync.session local (pure initial)
  let start = _.header <$> Sync.offer context "b"
      expect mark = do
        sent <- start
        check (toMaybe sent.received == Just mark) "A late completion rewound a peer cursor"
  old <- start
  Sync.complete context old (remote { generation: other, sequence: 9.0 })
  Sync.complete context old (remote { generation: other, sequence: 8.0 })
  expect { generation: other, sequence: 9.0 }
  previous <- start
  Sync.complete context previous (remote { generation: next, sequence: 0.0 })
  Sync.complete context previous (remote { generation: other, sequence: 10.0 })
  expect { generation: next, sequence: 0.0 }

  let last = initial { watermark = { generation, sequence: 9007199254740991.0 } }
      row = { id: "c", host: "", port: 0, revision: 1.0, removed: true }
  fresh <- Sync.record Nothing last (Membership.merge last.table (Map.singleton row.id row))
  check (fresh.watermark.generation /= generation) "Reused an exhausted generation"
  source <- Sync.outgoing fresh ((remote { generation: next, sequence: 0.0 }) { received = notNull last.watermark })
  payload <- source
  check ((payload >>= toMaybe <<< Wire.syncBatchCodec.decode) == Just { changes: [ row ] })
    "Sequence rollover lost the change"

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

verify :: Uint8Array -> Uint8Array -> Uint8Array -> Effect (Promise Unit)
verify header batch heartbeat = fromAff do
  liftEffect do
    wire header batch heartbeat
    framing
    stream
    cursors
    convergence
    Gossip.verify
  persistence
  Tcp.verify
  Loopback.verify
  liftEffect $ log "Cluster passed Protobuf, convergence, persistence, UDP gossip and streaming TCP checks"
