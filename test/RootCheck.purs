module Test.Cluster.RootCheck (verify) where

import Prelude

import Cluster as Cluster
import Cluster.Gossip as Gossip
import Cluster.Merkle as Merkle
import Cluster.Reconcile as Reconcile
import Cluster.Tcp as Tcp
import Cluster.Udp as Udp
import Cluster.Wire as Wire
import Control.Promise (toAffE)
import Data.Array as Array
import Data.Foldable (for_)
import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe)
import Effect.Aff (Aff, bracket)
import Effect.Class (liftEffect)
import Effect.Ref as Ref
import Effect.Uncurried (mkEffectFn4)
import Proto.Message (encode)
import Proto.Uint8Array as Bytes
import Test.Cluster.Loopback (bindUdp, check, closeUdp, config, host, removed, send, withPeer)
import Test.Cluster.Store (store)

-- The responder must include the change from the probe in its ACK root.
responder :: Aff Unit
responder = withPeer (config "b" []) \b -> do
  let change = removed "old"
      index = Reconcile.insert change Reconcile.empty
      session = { local: { clusterId: "test", nodeId: "a" }, current: pure index }
  queue <- liftEffect (Ref.new (Gossip.enqueue [ change ] Gossip.empty))
  bracket (Udp.listen host 0 session queue (const (pure unit)) Nothing) (liftEffect <<< Udp.close) \udp -> do
    scheduled <- Udp.probe udp b.node true "00000000-0000-4000-8000-000000000001"
    check ((scheduled.reply >>= _.root) == Just
      { digest: (Merkle.summary index.tree).digest, sum: index.sum, reverse: false })
      "Responder advertised its root or revision sum before merging probe changes"
    ordinary <- Udp.probe udp b.node false "00000000-0000-4000-8000-000000000002"
    check (map _.root ordinary.reply == Just Nothing) "Ordinary heartbeat unexpectedly returned a root"

-- Count TCP handshakes even when the trees would match and transfer no
-- records. Two seeds exercise the independent rotation at a 30-tick interval.
schedule :: Aff Unit
schedule = do
  let first = removed "first"
      missing = removed "missing"
      initial = Reconcile.insert first Reconcile.empty
      complete = Reconcile.insert missing initial
      digest view = (Merkle.summary view.tree).digest
      probe view = Wire.Check { digest: digest view, sum: view.sum, fingerprint: view.fingerprint }
  probes <- liftEffect (Ref.new [])
  handshakes <- liftEffect (Ref.new [])
  index <- liftEffect (Ref.new initial)
  let serve nodeId use = do
        let current = Ref.modify_ (flip Array.snoc nodeId) handshakes *> Ref.read index
            session = { local: { clusterId: "test", nodeId }, current }
            receive socket bytes port addr = for_ (toMaybe (Wire.heartbeatCodec.decode bytes)) \msg -> do
              seen <- Ref.modify (flip Array.snoc { nodeId, kind: msg.kind }) probes
              view <- Ref.read index
              let tick = Array.length seen
                  checked hash = Wire.Checked { digest: hash, sum: view.sum, reverse: false }
                  reply nonce kind changes = do
                    raw <- encode Wire.heartbeatCodec
                      { clusterId: "test", sender: nodeId, recipient: "a", nonce, kind, changes }
                    void (send socket raw port addr)
                  stale = [ removed "stale" ]
              -- A plain probe cannot accept a digest, and a root check
              -- cannot accept a stale nonce, missing or truncated digest.
              when (tick == 2) (reply msg.nonce (checked (digest view)) stale)
              when (tick == 31) do
                reply "00000000-0000-4000-8000-000000000099" (checked (digest initial)) []
                reply msg.nonce Wire.Ack stale
                reply msg.nonce (checked (Bytes.slice (digest view) 0 31)) stale
              let answer = case msg.kind of
                    Wire.Check _ -> checked (digest view)
                    _ -> Wire.Ack
              reply msg.nonce answer (if tick == 1 then [ first ] else [])
        bracket (Tcp.listen host 0 session (const (pure unit))) (liftEffect <<< Tcp.close) \tcp -> do
          port <- liftEffect (Tcp.port tcp)
          let start = bindUdp { hostname: host, port, socket: { "data": mkEffectFn4 receive } }
          bracket (toAffE start) (liftEffect <<< closeUdp) \_ -> use { id: nodeId, host, port }
  serve "b" \b -> serve "c" \c -> do
    saved <- liftEffect (store [])
    withPeer ((config "a" [ b, c ]) { storage = saved.storage }) \a -> do
      let tick = Cluster.gossip a.cluster
      tick
      calls <- liftEffect (Ref.read handshakes)
      writes <- liftEffect saved.writes
      check (Array.null calls && writes == [ [ first ] ]) "Compared roots before applying the UDP reply"
      for_ (Array.range 2 30) (const tick)
      liftEffect (Ref.write complete index)
      for_ (Array.range 31 61) (const tick)
      seen <- liftEffect (Ref.read probes)
      let scheduled = Array.filter (\p -> p.kind /= Wire.Probe) seen
          expected 1 = probe Reconcile.empty
          expected 31 = probe initial
          expected 61 = probe complete
          expected _ = Wire.Probe
      check (map _.kind seen == map expected (Array.range 1 61)
        && map _.nodeId scheduled == [ "b", "c", "b" ]) "Incorrect UDP root check schedule"
      check (map _.nodeId (Array.slice 29 33 seen) == [ "c", "c", "b", "c" ])
        "A scheduled check skipped the next ordinary peer"
      allCalls <- liftEffect (Ref.read handshakes)
      allWrites <- liftEffect saved.writes
      check (allCalls == [ "c" ] && allWrites == [ [ first ], [ missing ] ])
        "Unexpected TCP repair or invalid UDP changes"

verify :: Aff Unit
verify = responder *> schedule
