module Test.Cluster.Fingerprint (verify) where

import Prelude

import Cluster as Cluster
import Cluster.Fingerprint as Fingerprint
import Cluster.Gossip as Gossip
import Cluster.Membership as Membership
import Cluster.Reconcile as Reconcile
import Cluster.Tcp as Tcp
import Cluster.Udp as Udp
import Data.Array as Array
import Data.Foldable (foldl, for_)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Data.String.CodeUnits as String
import Effect (Effect)
import Effect.Aff (Aff, bracket)
import Effect.Class (liftEffect)
import Effect.Exception (throw)
import Effect.Ref as Ref
import Proto.Uint8Array as Bytes
import Test.Cluster.Loopback (check, config, host, removed, withPeer)

incremental :: Effect Unit
incremental = do
  -- Exercise both ends of the 32-bit mask and two IDs in bucket 31.
  let a = removed "node6"
      b = removed "node15"
      c = removed "node46"
      initial = Reconcile.insert a (Reconcile.insert b Reconcile.empty)
      joined = Reconcile.insert c initial
      vector first last = Bytes.fromArray ([ first ] <> Array.replicate 30 0 <> [ last ])
  unless (Fingerprint.bucket a.id == 0 && Fingerprint.bucket b.id == 31
    && Fingerprint.bucket c.id == 31 && initial.fingerprint == vector 134 28
    && joined.fingerprint == vector 134 36 && Reconcile.empty.fingerprint == vector 0 0) $
      throw "Unexpected membership fingerprint or mutation of an earlier index"
  let uncovered = Fingerprint.differsOutside joined.fingerprint Fingerprint.empty
  unless (uncovered [ a ] && uncovered [ b ] && not (uncovered [ a, c ])) $
    throw "A reply must mask exactly the buckets of its records"

  let live row = row { removed = false, host = host, port = 9000, revision = 3.0 }
      moved = (live a) { port = 9001 }
      merge rows index =
        let batch = foldl (\acc row -> Map.insert row.id row acc) Map.empty rows
        in Reconcile.update (Membership.merge index.table batch) index
      updated = merge [ moved, b ] (merge [ live a, live b ] joined)
      final = merge [ b { revision = 4.0 }, a ] updated
      restore = Array.foldRecM (\index row -> _.index <$> Reconcile.restore row index) Reconcile.empty
  unless (map _.fingerprint (restore [ c, live b, moved ]) == Just updated.fingerprint
    && map _.fingerprint (restore [ moved, c, b { revision = 4.0 } ]) == Just final.fingerprint
    && joined.fingerprint == vector 134 36) $
      throw "Fingerprint drifted across a batch, endpoint conflict, stale row or removal"

-- Both peers know the long IDs. The only missing record is queued after
-- them and cannot fit in this reply. Masking the whole queue would hide it.
overflow :: Aff Unit
overflow = do
  let tombstone id = (removed id) { revision = 1.0 }
      missing = tombstone "z"
      prefix = String.fromCharArray (Array.replicate 92 'p')
      rows = Array.take 14 $ Array.filter (\row -> Fingerprint.bucket row.id /= Fingerprint.bucket missing.id)
        (map (\n -> tombstone (prefix <> show n)) (Array.range 1 32))
      index = foldl (flip Reconcile.insert) Reconcile.empty rows
      session = { local: { clusterId: "test", nodeId: "a" }, current: pure index }
  received <- liftEffect (Ref.new [])
  queue <- liftEffect (Ref.new Gossip.empty)
  let apply batch = Ref.modify_ (_ <> Array.fromFoldable batch) received
  bracket (Tcp.listen host 0 session apply) (liftEffect <<< Tcp.close) \tcp -> do
    port <- liftEffect (Tcp.port tcp)
    let start = Udp.listen host port session queue (const (pure unit)) Nothing
    bracket start (liftEffect <<< Udp.close) \udp ->
      withPeer (config "b" [ { id: "a", host, port } ]) \b -> do
        liftEffect $ for_ (Array.snoc rows missing) \row -> Cluster.remove b.cluster row.id
        nonce <- liftEffect Udp.newNonce
        Tcp.withInvitation tcp b.node nonce \invitation -> do
          probe <- Udp.probe udp b.node true nonce
          case probe.reply of
            Just { root: Just root, changes } ->
              check (root.reverse && not (Map.isEmpty changes) && Map.size changes < Array.length rows
                && not (Map.member missing.id changes)) "Unsent gossip masked the only remaining difference"
            _ -> check false "Missing scheduled reply for an oversized gossip queue"
          complete <- Tcp.awaitReverse invitation (\incoming -> incoming.run apply)
          writes <- liftEffect (Ref.read received)
          check (complete && writes == [ missing ]) "Expected only the unsent record on reverse TCP"

verify :: Aff Unit
verify = liftEffect incremental *> overflow
