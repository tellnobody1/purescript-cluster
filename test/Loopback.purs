module Test.Cluster.Loopback
  ( verify, Socket, bindUdp, closeUdp, send, Peer, config, withPeer, host, removed, check
  ) where

import Prelude

import Cluster (Cluster, Node, Reachability(..))
import Cluster as Cluster
import Cluster.Membership (Membership)
import Cluster.Merkle as Merkle
import Cluster.Reconcile as Reconcile
import Cluster.Sync as Sync
import Cluster.Tcp as Tcp
import Cluster.Wire as Wire
import Control.Promise (Promise, toAffE)
import Data.Array as Array
import Data.Either (either, isLeft)
import Data.Foldable (all, any, fold, foldl, for_)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe)
import Effect (Effect, foreachE)
import Effect.Aff (Aff, attempt, bracket, error, throwError)
import Effect.Class (liftEffect)
import Effect.Exception (message, throw)
import Effect.Ref as Ref
import Effect.Uncurried (EffectFn4, mkEffectFn4)
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes
import Test.Cluster.Store (store)

type Peer = { cluster :: Cluster, node :: Node }

host :: String
host = "127.0.0.1"

config :: String -> Array Node -> Cluster.Config
config nodeId seeds =
  { clusterId: "test", nodeId, seeds, host, port: 0
  , storage: { load: const (pure unit), save: const (pure unit) }
  }

withPeer :: Cluster.Config -> (Peer -> Aff Unit) -> Aff Unit
withPeer opts use = bracket (Cluster.open opts) (liftEffect <<< Cluster.close) \cluster ->
  use { cluster, node: { id: opts.nodeId, host: opts.host, port: Cluster.port cluster } }

active :: Node -> Cluster.Change
active node = { id: node.id, host: node.host, port: node.port, revision: 1.0, removed: false }

removed :: String -> Cluster.Change
removed id = { id, host: "", port: 0, removed: true, revision: 2.0 }

-- Five-digit suffixes keep the IDs in order and at the 96-byte limit.
tombstones :: Int -> Int -> Array Cluster.Change
tombstones lo hi =
  let prefix = fold (Array.replicate 91 "b")
  in map (removed <<< append prefix <<< show) (Array.range lo hi)

withRestored :: Cluster.Config -> Array Cluster.Change -> (Peer -> Aff Unit) -> Aff Unit
withRestored opts changes = withPeer (opts { storage = opts.storage { load = foreachE changes } })

type Replica = { session :: Sync.Session, applyBatch :: Membership -> Effect Unit }

replica :: String -> Array Cluster.Change -> Effect Replica
replica nodeId rows = do
  index <- Ref.new (foldl (flip Reconcile.insert) Reconcile.empty rows)
  let session = { local: { clusterId: "test", nodeId }, current: Ref.read index }
      applyBatch incoming = Ref.modify_ (\view -> foldl (flip Reconcile.insert) view incoming) index
  pure { session, applyBatch }

check :: Boolean -> String -> Aff Unit
check ok reason = unless ok (throwError (error reason))

expectIds :: Peer -> Array String -> Aff Unit
expectIds peer expected = do
  ids <- map _.id <$> liftEffect (Cluster.members peer.cluster)
  check (ids == expected) ("Expected " <> show expected <> ", saw " <> show ids)

expectHealth :: Peer -> String -> Reachability -> Aff Unit
expectHealth from id expected = do
  members <- liftEffect $ Cluster.members from.cluster
  check (any (\m -> m.id == id && m.reachability == expected) members)
    ("Unexpected reachability from " <> from.node.id <> " to " <> id)

-- Check the records selected for application before the storage merge.
-- Matching inline candidates must never reach this callback.
expectRecords :: Peer -> Replica -> Array Cluster.Change -> Aff Unit
expectRecords server reader expected = do
  batches <- liftEffect (Ref.new [])
  Tcp.request server.node reader.session \incoming -> do
    reader.applyBatch incoming
    Ref.modify_ (flip Array.snoc (Array.fromFoldable incoming)) batches
  actual <- Array.concat <$> liftEffect (Ref.read batches)
  check (actual == expected) ("Unexpected sync records " <> show (map _.id (Array.take 5 actual)))

discovery :: Aff Unit
discovery = withPeer (config "a" []) \a -> withPeer (config "b" [ a.node ]) \b ->
  withPeer (config "c" [ b.node ]) \c -> do
    expectIds b []
    liftEffect do
      Cluster.join a.cluster a.node
      Cluster.join a.cluster b.node
      Cluster.join c.cluster c.node
    Cluster.gossip b.cluster
    Cluster.gossip a.cluster
    Cluster.gossip c.cluster
    expectIds a [ "a", "b" ]
    reader <- liftEffect $ replica "e" []
    expectRecords a reader [ active a.node, active b.node ]
    -- A learns about C via UDP and can immediately forward that change over TCP.
    Cluster.gossip a.cluster
    expectRecords a reader [ active c.node ]
    for_ [ a, b, c ] \peer -> expectIds peer [ "a", "b", "c" ]
    expectHealth a "b" Reachable
    expectHealth c "b" Reachable
    withPeer ((config "d" [ a.node ]) { clusterId = "other" }) \other -> do
      liftEffect $ Cluster.join other.cluster other.node
      Cluster.gossip other.cluster
      expectIds other [ "d" ]
      expectIds a [ "a", "b", "c" ]
    liftEffect $ Cluster.remove a.cluster "b"
    Cluster.gossip a.cluster
    expectIds c [ "a", "c" ]
    Cluster.gossip b.cluster
    for_ [ a, b, c ] \peer -> expectIds peer [ "a", "c" ]

-- One missed update and hundreds of tombstones existed before restart.
-- The restarted peer has no pending deltas. Only periodic TCP can repair B.
repair :: Aff Unit
repair = withPeer (config "a" []) \a -> withPeer (config "b" [ a.node ]) \b -> do
  liftEffect do
    Cluster.join a.cluster a.node
    Cluster.join a.cluster b.node
  Cluster.gossip b.cluster
  expectHealth b "a" Reachable
  liftEffect $ Cluster.close a.cluster
  Cluster.gossip b.cluster
  expectHealth b "a" Unreachable
  expectIds b [ "a", "b" ]
  let changes = [ removed "b" ] <> map (removed <<< append "old-" <<< show) (Array.range 1 500)
  bytes <- encode Wire.syncFrameCodec (Wire.emptyFrame { changes = changes })
  check (Bytes.length bytes > 1200) "TCP repair must exceed a datagram"
  withRestored ((config "a" []) { port = a.node.port }) changes \restarted -> do
    for_ (Array.range 3 30) \_ -> Cluster.gossip b.cluster
    expectHealth b "a" Reachable
    expectIds b [ "a", "b" ]
    Cluster.gossip b.cluster
    expectIds b [ "a" ]
    expectIds restarted [ "a" ]

-- After both addresses change, each node knows only its own new membership
-- record. The configured seed is the only route to the other node.
movedSeeds :: Aff Unit
movedSeeds = withPeer (config "a" []) \oldA -> withPeer (config "b" []) \oldB -> do
  let previous = map active [ oldA.node, oldB.node ]
  withPeer (config "a" []) \reserved ->
    withRestored (config "b" [ reserved.node ]) previous \b -> do
      liftEffect $ Cluster.close reserved.cluster
      withRestored ((config "a" [ b.node ]) { port = reserved.node.port }) previous \a -> do
        liftEffect do
          Cluster.close oldA.cluster
          Cluster.close oldB.cluster
          Cluster.join a.cluster a.node
          Cluster.join b.cluster b.node
        Cluster.gossip a.cluster
        for_ [ a, b ] \peer -> do
          ports <- map _.port <$> liftEffect (Cluster.members peer.cluster)
          check (ports == [ a.node.port, b.node.port ]) "Stale member hid the configured seed"
        expectHealth a "b" Unknown
        Cluster.gossip a.cluster
        expectHealth a "b" Reachable

-- A store can emit IDs out of order. The removed seed is still B's first
-- contact, followed by the active peer discovered solely from storage.
restoredContacts :: Aff Unit
restoredContacts = withPeer (config "a" []) \a ->
  withRestored (config "c" []) [ removed "c" ] \c -> do
    liftEffect $ Cluster.join c.cluster c.node
    withRestored (config "b" [ c.node ]) [ removed "c", active a.node ] \b -> do
      expectIds b [ "a" ]
      Cluster.gossip b.cluster
      expectIds b [ "a", "c" ]
      expectHealth b "c" Reachable
      Cluster.gossip b.cluster
      expectHealth b "a" Reachable

-- B's rejoin in the UDP reply must not invalidate the rest of the repair.
concurrentRejoin :: Aff Unit
concurrentRejoin = do
  let missing = tombstones 10000 10699
  withRestored (config "b" []) ([ removed "b", removed "c" ] <> missing) \b -> do
    liftEffect $ Cluster.join b.cluster b.node
    let local = [ active b.node, active { id: "c", host, port: 7946 }, removed "d" ]
    saved <- liftEffect $ store local
    withPeer ((config "a" []) { storage = saved.storage }) \a -> do
      Cluster.gossip a.cluster
      expectIds a [ "b" ]
      expectHealth a "b" Reachable
      writes <- liftEffect saved.writes
      let expected = [ (active b.node) { revision = 3.0 } ] <> missing <> [ removed "c" ]
      check (Array.length writes > 1 && Array.concat writes == expected)
        "A rejoin interfered with later batches"

reconciliation :: Aff Unit
reconciliation = do
  let shared = map (removed <<< append "x" <<< show) (Array.range 100 149 <> Array.range 151 199)
      w = active { id: "w", host, port: 7945 }
      x = { id: "x150", host, port: 7946 }
      y = { id: "x150-child", host, port: 7947 }
      z = { id: "z", host, port: 7948 }
      moved = (active z) { port = 7949, revision = 2.0 }
  saved <- liftEffect $ store (shared <> [ active x ])
  reader <- liftEffect $ replica "b" (Array.reverse shared)
  other <- liftEffect $ replica "c" (shared <> [ w ])
  let opts = (config "a" []) { storage = saved.storage }
  withPeer opts \a -> do
    -- B already has 99 of the 100 records in a different insertion order.
    expectRecords a reader [ active x ]
    expectRecords a reader []
    liftEffect do
      Cluster.remove a.cluster x.id
      Cluster.join a.cluster y
      Cluster.join a.cluster z
      Cluster.join a.cluster (z { port = moved.port })
    expectRecords a reader [ removed x.id, active y, moved ]
    expectRecords a reader []
    expectRecords a other [ removed x.id, active y, moved ]
    expectRecords a other []
    -- Removing Y while B receives W must not change the view being traversed.
    Tcp.request a.node reader.session \incoming -> do
      unless (incoming == Map.singleton w.id w) (throw "Unexpected forwarded change")
      reader.applyBatch incoming
      Cluster.remove a.cluster y.id
    expectRecords a reader [ removed y.id ]
  withPeer opts \restarted -> expectRecords restarted reader []

-- Equal revisions can hide different endpoints or a concurrent removal.
conflicts :: Aff Unit
conflicts = do
  let x = active { id: "x", host, port: 7946 }
      y = x { id = "y", revision = 2.0 }
  withRestored (config "b" []) [ x, removed y.id ] \b ->
    withRestored (config "a" [ b.node ]) [ x { port = 7947 }, y ] \a -> do
      Cluster.gossip a.cluster
      for_ [ a, b ] \peer -> do
        members <- liftEffect $ Cluster.members peer.cluster
        check (map _.id members == [ "x" ] && map _.port members == [ 7947 ])
          "Equal-revision conflicts did not converge"

-- A failed final batch leaves earlier batches visible and durable. A replay
-- writes only what was missing, without publishing the failed removal early.
failedSave :: Aff Unit
failedSave = do
  saved <- liftEffect $ store [ active { id: "z", host, port: 7946 } ]
  failed <- liftEffect (Ref.new [])
  let changes = [ active { id: "a", host, port: 7947 } ] <> tombstones 10000 10699 <> [ removed "z" ]
      save rows = do
        previous <- Ref.read failed
        if Array.null previous && any (\row -> row.id == "z") rows
          then Ref.write rows failed *> throw "disk full"
          else saved.storage.save rows
  withPeer ((config "a" []) { storage = saved.storage { save = save } }) \a -> do
    sender <- liftEffect $ replica "b" changes
    let request = Tcp.request a.node sender.session sender.applyBatch
    result <- attempt request
    check (isLeft result) "Acknowledged a failed membership write"
    expectIds a [ "a", "z" ]
    committed <- liftEffect saved.writes
    missing <- liftEffect (Ref.read failed)
    check (not (Array.null committed) && Array.concat committed <> missing == changes)
      "Failed save lost earlier commits or published the failed batch"
    request
    expectIds a [ "a" ]
    retried <- liftEffect saved.writes
    check (Array.concat retried == changes) "Replay rewrote previously saved records"

-- Failing to save a response must surface locally. Trying the alternate
-- seed would upload A's records there and hide the storage failure.
failedResponse :: Aff Unit
failedResponse = withPeer (config "b" []) \seed -> do
  let live id = active { id, host, port: 7946 }
      records = [ live "a" ] <> tombstones 10000 10699 <> [ live "z" ]
  withRestored (config "b" []) records \b -> do
    saved <- liftEffect $ store [ active b.node ]
    let save rows = do
          when (any (\row -> row.id == "z") rows) (throw "disk full")
          saved.storage.save rows
    withPeer ((config "a" [ seed.node ]) { storage = saved.storage { save = save } }) \a -> do
      result <- attempt (Cluster.gossip a.cluster)
      check (either (\err -> message err == "disk full") (const false) result) "Lost a local save error"
      expectIds a [ "a", "b" ]
      expectIds seed []
    prefix <- Array.concat <$> liftEffect saved.writes
    check (not (Array.null prefix) && prefix == Array.take (Array.length prefix) records)
      "Lost the prefix committed before the failed save"
    -- After a restart the committed prefix must not be applied again.
    persisted <- Array.fromFoldable <$> liftEffect saved.rows
    restarted <- liftEffect $ replica "a" persisted
    expectRecords b restarted (Array.drop (Array.length prefix) records)

-- A restored seed sends empty ACKs. B must choose its successor C for both
-- transports and carry the successful probe through initial discovery.
bootstrap :: Aff Unit
bootstrap = withPeer (config "c" []) \old -> withPeer (config "d" [ old.node ]) \d -> do
  liftEffect $ Cluster.close old.cluster
  Cluster.gossip d.cluster
  expectIds d []
  withRestored ((config "c" []) { port = old.node.port }) [ active old.node ] \c -> do
    withPeer (config "a" []) \a -> withPeer (config "b" [ a.node, c.node ]) \b -> do
      Cluster.gossip b.cluster
      expectIds b [ "c" ]
      expectHealth b "c" Reachable
    -- D's failed initial sync must be retried before the regular interval.
    for_ (Array.range 1 5) \_ -> Cluster.gossip d.cluster
    expectIds d [ "c" ]

foreign import data Socket :: Type
foreign import bindUdp ::
  { hostname :: String, port :: Int, socket :: { "data" :: EffectFn4 Socket Uint8Array Int String Unit } }
  -> Effect (Promise Socket)
foreign import udpPort :: Socket -> Effect Int
foreign import closeUdp :: Socket -> Effect Unit
foreign import send :: Socket -> Uint8Array -> Int -> String -> Effect Boolean

-- A UDP-only peer drops the first probe, then replies without a TCP server.
-- A spoofed nonce and a response crossing a rejoin must both be ignored.
udpOnly :: Aff Unit
udpOnly = withPeer (config "a" []) \a -> do
  seen <- liftEffect (Ref.new [])
  let receive socket bytes port addr = for_ (toMaybe (Wire.heartbeatCodec.decode bytes)) \msg -> do
        packets <- Ref.modify (flip Array.snoc msg) seen
        let n = Array.length packets
            bad = { id: "stale", host, port, revision: 1.0, removed: false }
            kind = case msg.kind of
              Wire.Check _ -> Wire.Checked
                { digest: (Merkle.summary Merkle.empty).digest, sum: Reconcile.empty.sum, reverse: false }
              _ -> Wire.Ack
            reply nonce changes = do
              raw <- encode Wire.heartbeatCodec
                (msg { sender = "b", recipient = "a", kind = kind, nonce = nonce, changes = changes })
              void (send socket raw port addr)
        when (n == 1) $ reply "00000000-0000-4000-8000-000000000099" [ bad ]
        when (n == 4) do
          bound <- udpPort socket
          Cluster.remove a.cluster "b"
          Cluster.join a.cluster { id: "b", host, port: bound }
        when (n > 1) (reply msg.nonce (if n == 4 then [ bad ] else []))
      start = bindUdp { hostname: host, port: 0, socket: { "data": mkEffectFn4 receive } }
  bracket (toAffE start) (liftEffect <<< closeUdp) \socket -> do
    port <- liftEffect $ udpPort socket
    let b = { id: "b", host, port }
    failed <- attempt (withPeer ((config "x" []) { port = port }) (const (pure unit)))
    check (isLeft failed) "Shared port collision did not fail"
    liftEffect $ Cluster.join a.cluster b
    Cluster.gossip a.cluster
    expectHealth a "b" Reachable
    expectIds a [ "b" ]
    Cluster.gossip a.cluster
    Cluster.gossip a.cluster
    expectHealth a "b" Unknown
    expectIds a [ "b" ]
    packets <- liftEffect $ Ref.read seen
    check (map (Array.length <<< _.changes) packets == [ 1, 1, 1, 0 ]) "Incorrect UDP retransmission budget"

-- No UDP listener on the destination. TCP must still repair membership,
-- but a successful stream cannot stand in for the missing ACK.
tcpOnly :: Aff Unit
tcpOnly = withPeer (config "a" []) \a -> do
  peer <- liftEffect $ replica "b" [ active { id: "c", host, port: 7946 } ]
  let start = Tcp.listen host 0 peer.session peer.applyBatch
  bracket start (liftEffect <<< Tcp.close) \server -> do
    port <- liftEffect $ Tcp.port server
    liftEffect $ Cluster.join a.cluster { id: "b", host, port }
    Cluster.gossip a.cluster
    expectIds a [ "b", "c" ]
    expectHealth a "b" Unreachable

-- Replace B at the same address while the request is in flight. The old
-- connection can still reply, but its new record must never reach storage.
staleResponse :: Aff Unit
staleResponse = withPeer (config "a" []) \a -> do
  peer <- liftEffect $ replica "b" [ active { id: "c", host, port: 7946 } ]
  bound <- liftEffect (Ref.new 0)
  -- The first reply can already carry C. Replace B after receiving
  -- the request and before taking the responder's immutable view.
  let replace = do
        port <- Ref.read bound
        Cluster.remove a.cluster "b"
        Cluster.join a.cluster { id: "b", host, port }
        peer.session.current
      session = peer.session { current = replace }
  bracket (Tcp.listen host 0 session peer.applyBatch) (liftEffect <<< Tcp.close) \server -> do
    port <- liftEffect (Tcp.port server)
    liftEffect (Ref.write port bound)
    liftEffect $ Cluster.join a.cluster { id: "b", host, port }
    Cluster.gossip a.cluster
    expectIds a [ "b" ]
    expectHealth a "b" Unknown

-- A sends more than 4 MiB of tombstones. B has several additional batches
-- to return, ending with a live record. Both peers persist only the gaps.
largeSync :: Aff Unit
largeSync = do
  let changes = tombstones 10000 48999
      extra = tombstones 49000 49999 <> [ active { id: "z", host, port: 7946 } ]
  -- Every tombstone has the same encoded length.
  empty <- encode Wire.syncFrameCodec Wire.emptyFrame
  sample <- encode Wire.syncFrameCodec (Wire.emptyFrame { changes = Array.take 1 changes })
  let rowBytes = Bytes.length sample - Bytes.length empty
  check (rowBytes * Array.length changes > 4 * 1024 * 1024) "Expected over 4 MiB of records"
  receiver <- liftEffect (store extra)
  sender <- liftEffect (store changes)
  let optsA seed = (config "a" [ seed ]) { storage = sender.storage }
      optsB = (config "b" []) { storage = receiver.storage }
  withPeer optsB \b -> do
    withPeer (optsA b.node) \a -> do
      Cluster.gossip a.cluster
      expectIds a [ "z" ]
    -- A fresh process reconstructs the same root from the stored records.
    withPeer (optsA b.node) \restarted -> do
      expectIds restarted [ "z" ]
      Cluster.gossip restarted.cluster
  for_ [ { side: receiver, expected: changes }, { side: sender, expected: extra } ] \{ side, expected } -> do
    writes <- liftEffect side.writes
    check (Array.length writes > 1 && Array.concat writes == expected)
      "Expected multiple batches of missing records with no duplicate writes"
    for_ writes \batch -> do
      bytes <- encode Wire.syncFrameCodec (Wire.emptyFrame { changes = batch })
      check (not (Array.null batch) && Bytes.length bytes <= Sync.maxPayload) "Invalid persistence batch size"
    rows <- liftEffect side.rows
    let present entry = Map.lookup entry.id rows == Just entry
    check (Map.size rows == Array.length changes + Array.length extra && all present extra && all present changes)
      "Missing records after sync and restart"

mutualRemoval :: Aff Unit
mutualRemoval = withPeer (config "a" []) \a -> withPeer (config "b" [ a.node ]) \b -> do
  liftEffect do
    Cluster.join a.cluster a.node
    Cluster.join a.cluster b.node
  Cluster.gossip b.cluster
  liftEffect do
    Cluster.remove a.cluster "b"
    Cluster.remove b.cluster "a"
  Cluster.gossip b.cluster
  expectIds a []
  expectIds b []

verify :: Aff Unit
verify = do
  discovery
  repair
  movedSeeds
  restoredContacts
  concurrentRejoin
  reconciliation
  conflicts
  failedSave
  failedResponse
  bootstrap
  udpOnly
  tcpOnly
  staleResponse
  mutualRemoval
  largeSync
