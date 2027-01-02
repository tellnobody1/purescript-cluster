module Cluster.Gossip (Queue, Packet, empty, enqueue, packet, maxDatagram) where

import Prelude

import Cluster.Membership (Change)
import Cluster.Wire (Heartbeat, changeCodec, heartbeatCodec, vectorSize)
import Data.Array as Array
import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe)
import Data.Set as Set
import Proto.Uint8Array as Bytes

maxDatagram :: Int
maxDatagram = 1200

capacity :: Int
capacity = 256

newtype Queue = Queue (Array { change :: Change, sendsLeft :: Int })
type Packet = { message :: Heartbeat, remaining :: Queue }

empty :: Queue
empty = Queue []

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
-- Select once, before deciding whether to announce a reverse connection.
-- The explicit reverse flag costs the same for either value.
packet :: Heartbeat -> Queue -> Maybe Packet
packet header (Queue []) = Just { message: header { changes = [] }, remaining: empty }
packet header (Queue pending) = do
  bare <- toMaybe (heartbeatCodec.encode (header { changes = [] }))
  let
    base = Bytes.length bare
    fit i used = case Array.index pending i of
      Nothing -> i
      Just entry -> case toMaybe (changeCodec.encode entry.change) of
        Just bytes ->
          let next = used + vectorSize (Bytes.length bytes)
          in if next <= maxDatagram then fit (i + 1) next else i
        Nothing -> i
    retry entry
      | entry.sendsLeft > 1 = Just (entry { sendsLeft = entry.sendsLeft - 1 })
      | otherwise = Nothing
  if base > maxDatagram then Nothing
  else do
    let count = fit 0 base
        sent = Array.take count pending
        -- An entry too large even on its own must not block later changes.
        waiting = Array.drop (max 1 count) pending
    pure { message: header { changes = map _.change sent }
         , remaining: Queue (waiting <> Array.mapMaybe retry sent) }
