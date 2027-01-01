module Test.Cluster.RevisionSum (verify) where

import Prelude

import Cluster.Membership as Membership
import Cluster.Reconcile as Reconcile
import Cluster.RevisionSum as RevisionSum
import Data.Array as Array
import Data.Foldable (foldl)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Effect (Effect)
import Effect.Exception (throw)

verify :: Effect Unit
verify = do
  let boundary = { high: 2097152.0, low: 0.0 }
      previous = { high: 2097151.0, low: 4294967295.0 }
      next = RevisionSum.add 1.0 boundary
  unless (RevisionSum.add 1.0 previous == boundary && RevisionSum.add (-1.0) boundary == previous
       && next == { high: 2097152.0, low: 1.0 }
       && RevisionSum.compare previous boundary == LT && RevisionSum.compare next boundary == GT
       && RevisionSum.compare boundary boundary == EQ) $
    throw "Revision sum lost precision at the carry into bit 53"

  let live id revision = { id, host: "127.0.0.1", port: 7946, revision, removed: false }
      a = live "a" 4294967295.0
      b = live "b" 1.0
      c = live "c" 4.0
      removed = b { host = "", port = 0, revision = 3.0, removed = true }
      rejoined = b { revision = 4.0 }
      moved = c { port = 7947 }
      merge index rows =
        let incoming = foldl (\table row -> Map.insert row.id row table) Map.empty rows
        in Reconcile.update (Membership.merge index.table incoming) index
      initial = Reconcile.insert b (Reconcile.insert a Reconcile.empty)
      deleted = merge initial [ removed, c ]
      concurrent = merge deleted [ b, moved ]
      final = merge concurrent [ rejoined, a ]
      load = Array.foldRecM (\index row -> _.index <$> Reconcile.restore row index) Reconcile.empty
  unless (Reconcile.empty.sum == RevisionSum.zero && initial.sum == { high: 1.0, low: 0.0 }
       && deleted.sum == { high: 1.0, low: 6.0 } && concurrent.sum == deleted.sum
       && Map.lookup c.id concurrent.table == Just moved && final.sum == { high: 1.0, low: 7.0 }) $
    throw "Revision sum drifted after a batch, tombstone, equal revision or rejoin"
  unless (map _.sum (load [ c, a, removed ]) == Just deleted.sum
       && map _.sum (load [ rejoined, moved, a ]) == Just final.sum) $
    throw "Restored revision sum differs from incremental updates"
