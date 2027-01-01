module Test.Cluster.Loopback (verify) where

import Prelude

import Cluster (Cluster, Node, Reachability(..))
import Cluster as Cluster
import Cluster.Tcp as Tcp
import Cluster.Wire as Wire
import Control.Promise (Promise, toAffE)
import Data.Array as Array
import Data.Either (isLeft)
import Data.Foldable (any, for_)
import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe)
import Effect (Effect)
import Effect.Aff (Aff, attempt, bracket, error, throwError)
import Effect.Class (liftEffect)
import Effect.Ref as Ref
import Effect.Uncurried (EffectFn4, mkEffectFn4)
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

type Peer = { cluster :: Cluster, node :: Node }

host :: String
host = "127.0.0.1"

config :: String -> Array Node -> Cluster.Config
config nodeId seeds =
  { clusterId: "test", nodeId, seeds, host, port: 0
  , storage: { load: pure Nothing, save: const (pure unit) }
  }

withPeer :: Cluster.Config -> (Peer -> Aff Unit) -> Aff Unit
withPeer opts use = bracket (Cluster.open opts) (liftEffect <<< Cluster.close) \cluster ->
  use { cluster, node: { id: opts.nodeId, host: opts.host, port: Cluster.port cluster } }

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
    -- Between full syncs, A learns about C from B's UDP reply.
    Cluster.gossip a.cluster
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
  let removed id = { id, host: "", port: 0, removed: true, revision: 2.0 }
      changes = [ removed "b" ] <> map (removed <<< append "old-" <<< show) (Array.range 1 500)
  saved <- encode Wire.stateCodec { clusterId: "test", nodeId: "a", changes }
  check (Bytes.length saved > 1200) "TCP test snapshot must exceed a datagram"
  let opts = (config "a" []) { port = a.node.port, storage = { load: pure (Just saved), save: const (pure unit) } }
  withPeer opts \restarted -> do
    for_ (Array.range 3 30) \_ -> Cluster.gossip b.cluster
    expectHealth b "a" Reachable
    expectIds b [ "a", "b" ]
    Cluster.gossip b.cluster
    expectIds b [ "a" ]
    expectIds restarted [ "a" ]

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
            reply nonce changes = do
              raw <- encode Wire.heartbeatCodec
                (msg { sender = "b", recipient = "a", ack = true, nonce = nonce, changes = changes })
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
-- but a successful snapshot exchange cannot stand in for the missing ACK.
tcpOnly :: Aff Unit
tcpOnly = withPeer (config "a" []) \a -> do
  let handle bytes = case toMaybe (Wire.exchangeCodec.decode bytes) of
        Just { recipient: "b", state } | state.nodeId == "a" -> do
          let added = { id: "c", host, port: 7946, revision: 1.0, removed: false }
          Just <$> encode Wire.stateCodec (state { nodeId = "b", changes = [ added ] })
        _ -> pure Nothing
  bracket (Tcp.listen host 0 handle) (liftEffect <<< Tcp.close) \server -> do
    port <- liftEffect $ Tcp.port server
    liftEffect $ Cluster.join a.cluster { id: "b", host, port }
    Cluster.gossip a.cluster
    expectIds a [ "b", "c" ]
    expectHealth a "b" Unreachable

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
verify = discovery *> repair *> udpOnly *> tcpOnly *> mutualRemoval
