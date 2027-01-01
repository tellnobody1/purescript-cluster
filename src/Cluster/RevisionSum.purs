module Cluster.RevisionSum (Sum, zero, add, compare) where

import Prelude (Ordering(..), (+), (-), (<), (>=))
import Data.Ord as Ord

-- A uint32 revision times an Int member count fits in 63 bits. Keep the
-- two uint32 words separate so a unit change is exact even above 2^53.
type Sum = { high :: Number, low :: Number }

zero :: Sum
zero = { high: 0.0, low: 0.0 }

-- A single record's revision delta can carry or borrow at most once.
add :: Number -> Sum -> Sum
add delta { high, low } =
  let base = 4294967296.0
      next = low + delta
  in if next >= base then { high: high + 1.0, low: next - base }
     else if next < 0.0 then { high: high - 1.0, low: next + base }
     else { high, low: next }

compare :: Sum -> Sum -> Ordering
compare a b = case Ord.compare a.high b.high of
  EQ -> Ord.compare a.low b.low
  order -> order
