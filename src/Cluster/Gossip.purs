module Cluster.Gossip (Queue, empty, isEmpty, enqueue, packet, maxDatagram) where

import Prelude

import Cluster.Membership (Change)
import Cluster.Wire (Heartbeat, heartbeatCodec)
import Data.Array as Array
import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe)
import Data.Set as Set
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

maxDatagram :: Int
maxDatagram = 1200

capacity :: Int
capacity = 256

newtype Queue = Queue (Array { change :: Change, sendsLeft :: Int })

empty :: Queue
empty = Queue []

isEmpty :: Queue -> Boolean
isEmpty (Queue pending) = Array.null pending

-- One winning change per ID comes from the committed membership table.
-- TCP repairs missed changes, including those displaced by a bulk update.
enqueue :: Array Change -> Queue -> Queue
enqueue changes (Queue pending) =
  let
    fresh = map (\change -> { change, sendsLeft: 3 }) (Array.takeEnd capacity changes)
    ids = Set.fromFoldable (map _.change.id fresh)
    keep entry = not (Set.member entry.change.id ids)
  in
    if Array.length fresh == capacity then Queue fresh
    else Queue (Array.takeEnd capacity (Array.filter keep pending <> fresh))

-- Each repeated Protobuf message adds an independent tag, length and body.
-- Measure that increment once per candidate, including multi-byte lengths.
packet :: Heartbeat -> Queue -> Maybe { bytes :: Uint8Array, remaining :: Queue }
packet header (Queue pending) = do
  let encode changes = toMaybe (heartbeatCodec.encode (header { changes = changes }))
  bare <- encode []
  let
    base = Bytes.length bare
    fit i used = case Array.index pending i of
      Nothing -> i
      Just entry -> case encode [ entry.change ] of
        Just one | used + Bytes.length one - base <= maxDatagram ->
          fit (i + 1) (used + Bytes.length one - base)
        _ -> i
    retry entry
      | entry.sendsLeft > 1 = Just (entry { sendsLeft = entry.sendsLeft - 1 })
      | otherwise = Nothing
  if base > maxDatagram then Nothing
  else do
    let count = fit 0 base
        sent = Array.take count pending
        -- An entry too large even on its own must not block later changes.
        waiting = Array.drop (max 1 count) pending
    bytes <- if count == 0 then Just bare else encode (map _.change sent)
    pure { bytes, remaining: Queue (waiting <> Array.mapMaybe retry sent) }
