module Test.Cluster.Gossip (verify) where

import Prelude

import Cluster.Gossip (Queue, empty, enqueue, maxDatagram, packet)
import Cluster.Membership (Change)
import Cluster.Wire (Heartbeat, Kind(..), heartbeatCodec)
import Data.Array as Array
import Data.Foldable (for_)
import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe)
import Effect (Effect)
import Effect.Exception (throw)
import Proto.Message (encode)
import Proto.Uint8Array as Bytes

header :: Kind -> Heartbeat
header kind =
  { clusterId: "test", sender: "a", recipient: "b"
  , nonce: "00000000-0000-0000-0000-000000000001", kind, changes: []
  }

send :: Kind -> Queue -> Effect { changes :: Array Change, remaining :: Queue }
send kind queue = case packet (header kind) queue of
  Nothing -> throw "Failed to pack heartbeat"
  Just { message, remaining } -> do
    bytes <- encode heartbeatCodec message
    when (Bytes.length bytes > maxDatagram) $ throw "Oversized datagram"
    case toMaybe (heartbeatCodec.decode bytes) of
      Just msg | msg { changes = [] } == header kind -> pure { changes: msg.changes, remaining }
      _ -> throw "Malformed gossip packet"

verify :: Effect Unit
verify = do
  let change n = { id: "node-" <> show n, host: "127.0.0.1", port: 7946, revision: 1.0, removed: false }
      added = change 1
      removed = added { revision = 2.0, host = "", port = 0, removed = true }
      digest = Bytes.fromArray (Array.replicate 32 123)
      fingerprint = Bytes.fromArray (Array.range 0 31)
      sum = { high: 2097152.0, low: 4294967295.0 }
      rootCheck = Check { digest, sum, fingerprint }
      rootAck = Checked { digest, sum, reverse: true }
  first <- send Probe (enqueue [ added ] empty)
  a <- send rootCheck (enqueue [ removed ] first.remaining)
  b <- send Ack a.remaining
  c <- send rootAck b.remaining
  done <- send Probe c.remaining
  unless (first.changes == [ added ] && a.changes == [ removed ] && b.changes == a.changes
    && c.changes == a.changes && Array.null done.changes) $ throw "Stale or unbounded retransmission"

  let batch = map change (Array.range 1 300)
      expected = Array.takeEnd 256 batch
      drain kind items queue = do
        next <- send kind queue
        if Array.null next.changes then pure items
        else do
          when (Array.length items >= 768) $ throw "Resend queue did not drain"
          drain kind (items <> next.changes) next.remaining
  for_ [ rootCheck, rootAck ] \kind -> do
    sent <- drain kind [] (enqueue batch empty)
    unless (sent == expected <> expected <> expected) $ throw "Overflow or unfair gossip rotation"
