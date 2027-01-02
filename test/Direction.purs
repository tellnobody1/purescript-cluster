module Test.Cluster.Direction (verify) where

import Prelude

import Cluster as Cluster
import Cluster.Fingerprint as Fingerprint
import Cluster.Gossip as Gossip
import Cluster.Merkle as Merkle
import Cluster.Reconcile as Reconcile
import Cluster.Tcp as Tcp
import Cluster.Udp as Udp
import Cluster.Wire as Wire
import Control.Parallel (parOneOf)
import Control.Promise (toAffE)
import Data.Array as Array
import Data.Either (either, isLeft, isRight)
import Data.Foldable (for_)
import Data.Maybe (Maybe(..), maybe)
import Data.Nullable (toMaybe)
import Effect.AVar as Signal
import Effect.Aff (Aff, Milliseconds(..), attempt, bracket, delay, error, runAff_, throwError)
import Effect.Aff.AVar as AVar
import Effect.Class (liftEffect)
import Effect.Exception (message, throw)
import Effect.Ref as Ref
import Effect.Uncurried (mkEffectFn4)
import Proto.Message (encode)
import Test.Cluster.Loopback (bindUdp, check, closeUdp, config, host, removed, send, withPeer)
import Test.Cluster.Store (store)

data Scenario
  = NewerCaller | NewerPeer | EqualSum | Unrelated | Partial | Covered | Overtaken
  | Unconfirmed | LostReply | Dropped | FailedSave | FailedUdpSave | FailedTcpSave | Interrupted

derive instance Eq Scenario

rootCheck :: Reconcile.Index -> Wire.Kind
rootCheck index = Wire.Check
  { digest: (Merkle.summary index.tree).digest, sum: index.sum, fingerprint: index.fingerprint }

waitFor :: forall a. String -> Signal.AVar a -> Aff a
waitFor reason box = do
  result <- parOneOf [ Just <$> AVar.take box, delay (Milliseconds 2000.0) $> Nothing ]
  maybe (throwError (error reason)) pure result

-- B can send the TCP opening before its UDP reply arrives. Count
-- ordinary TCP connections separately to verify the fallback route.
direction :: Scenario -> Aff Unit
direction scenario = do
  let bidirectional = scenario == Interrupted || scenario == Overtaken
      partial = Array.elem scenario [ Partial, FailedUdpSave, FailedTcpSave ]
      failed = Array.elem scenario [ FailedSave, FailedUdpSave, FailedTcpSave ]
      fresh = (removed "z") { revision = if bidirectional then 3.0 else 2.0 }
      extra = (removed "y") { revision = 1.0 }
      stale = fresh { revision = 1.0 }
      live = fresh { removed = false, host = host, port = 7946 }
      before = case scenario of
        NewerCaller -> fresh
        EqualSum -> live
        _ -> stale
      remote = if scenario == NewerCaller then stale else fresh
      wrong = "12345678-1234-4567-89ab-000000000002"
      -- The extra tombstone puts the two sums on opposite sides of 2^32.
      shared = (removed "x") { revision = 4294967294.0 }
      base = Reconcile.insert remote (Reconcile.insert shared Reconcile.empty)
      index = if partial then Reconcile.insert extra base else base
      local = { clusterId: "test", nodeId: "b" }
      -- Partial leaves Z for TCP. Force an early opening even in Covered
      -- and Overtaken to check the caller re-evaluates after a racing reply.
      gossip
        | partial = [ extra ]
        | scenario == Unrelated = [ shared ]
        | scenario == Covered || scenario == Overtaken = [ fresh ]
        | otherwise = []
      speculative = not (Array.null gossip)
      reverse = speculative || Array.elem scenario [ NewerPeer, Dropped, FailedSave, Interrupted ]
      early = speculative || Array.elem scenario [ NewerPeer, Unconfirmed, LostReply ]
      failure = "directional save failed"
  saved <- liftEffect (store ([ shared, before ] <> if bidirectional then [ extra ] else []))
  calls <- liftEffect (Ref.new 0)
  incoming <- liftEffect (Ref.new [])
  interrupted <- liftEffect (Ref.new [])
  checks <- liftEffect (Ref.new [])
  packets <- liftEffect (Ref.new 0)
  guarded <- liftEffect (Ref.new false)
  done <- AVar.empty
  let receiveBatch rows = Ref.modify_ (_ <> Array.fromFoldable rows) incoming
      -- A saves Z and returns Y. Drop the connection before B can
      -- acknowledge Y. A must retry directly without saving Z twice.
      reverseBatch rows =
        if scenario == Interrupted then
          Ref.write (Array.fromFoldable rows) interrupted *> throw "Interrupted after handoff"
        else receiveBatch rows
      session = { local, current: Ref.modify_ (_ + 1) calls $> index }
      reply = Wire.Checked { digest: (Merkle.summary index.tree).digest, sum: index.sum, reverse }
      receive socket bytes port addr = do
        Ref.modify_ (_ + 1) packets
        for_ (toMaybe (Wire.heartbeatCodec.decode bytes)) \msg -> case msg.kind of
          Wire.Check _ -> do
            seen <- Ref.modify (flip Array.snoc msg.nonce) checks
            -- Duplicate IDs invalidate the entire announcement, even
            -- when its nonce and digest are correct.
            when (scenario == Covered) do
              invalid <- encode Wire.heartbeatCodec
                { clusterId: "test", sender: "b", recipient: "a", nonce: msg.nonce, kind: reply
                , changes: [ removed "invalid", removed "invalid" ]
                }
              void (send socket invalid port addr)
            raw <- encode Wire.heartbeatCodec
              { clusterId: "test", sender: "b", recipient: "a", nonce: msg.nonce, kind: reply
              , changes: gossip
              }
            let ack = void (send socket raw port addr)
                callback key = Tcp.requestWithNonce host key { id: "a", host: addr, port }
                  { local, current: pure index } reverseBatch
                start = runAff_ (\result -> void (Signal.tryPut result done)) (callback msg.nonce)
            when (Array.length seen == 1) do
              if early then do
                when reverse start
                -- Force the opening to race the ACK. A second connection
                -- with another nonce cannot claim the pending check.
                runAff_ (\result -> do
                  writes <- saved.writes
                  Ref.write (isLeft result && Array.null writes) guarded
                  unless (scenario == LostReply) ack) (callback wrong)
                unless reverse start
              else do
                ack
                when (reverse && scenario /= Dropped) start
          _ -> pure unit
      save rows
        | scenario == FailedSave = throw failure
        | scenario == FailedUdpSave && rows == [ extra ] = throw failure
        | scenario == FailedTcpSave && rows == [ fresh ] = throw failure
        | otherwise = saved.storage.save rows
  bracket (Tcp.listen host 0 session receiveBatch) (liftEffect <<< Tcp.close) \tcp -> do
    port <- liftEffect (Tcp.port tcp)
    let start = bindUdp { hostname: host, port, socket: { "data": mkEffectFn4 receive } }
        opts = (config "a" [ { id: "b", host, port } ]) { storage = saved.storage { save = save } }
    bracket (toAffE start) (liftEffect <<< closeUdp) \_ -> withPeer opts \a -> do
      tick <- attempt (Cluster.gossip a.cluster)
      if failed then
        check (either ((_ == failure) <<< message) (const false) tick) "Lost a reverse storage failure"
      else either throwError pure tick
      nonces <- liftEffect (Ref.read checks)
      sent <- liftEffect (Ref.read packets)
      nonce <- maybe (throwError (error "No scheduled check")) pure (Array.head nonces)
      check (sent == (if scenario == LostReply then 2 else 1) && nonces == Array.replicate sent nonce)
        "Unexpected UDP datagram or probe nonce"
      when early do
        safe <- liftEffect (Ref.read guarded)
        check safe "Accepted a wrong nonce or saved a record before the UDP reply"
      when (early || (reverse && scenario /= Dropped)) do
        result <- waitFor "Missing reverse completion" done
        let acknowledged = Array.elem scenario [ NewerPeer, Unrelated, Partial ]
        check (isRight result == acknowledged) "Incorrect persistence acknowledgment on reverse TCP"
      when (scenario == Interrupted) do
        attempted <- liftEffect (Ref.read interrupted)
        check (attempted == [ extra ]) "Callback failed before claiming the invitation"
        replay <- attempt (Tcp.requestWithNonce host nonce a.node { local, current: pure index } receiveBatch)
        check (isLeft replay) "Accepted a late callback after direct retry"
      count <- liftEffect (Ref.read calls)
      let forward = Array.elem scenario [ NewerCaller, EqualSum, Overtaken, Unconfirmed, LostReply, Dropped, Interrupted ]
      check (count == (if forward then 1 else 0)) "Unexpected ordinary TCP connection"
      uploads <- liftEffect (Ref.read incoming)
      writes <- liftEffect saved.writes
      let expectedWrites
            | scenario == Partial = [ [ extra ], [ fresh ] ]
            | scenario == FailedTcpSave = [ [ extra ] ]
            | failed || scenario == NewerCaller = []
            | otherwise = [ [ fresh ] ]
          expectedUpload
            | scenario == NewerCaller = [ fresh ]
            | bidirectional = [ extra ]
            | otherwise = []
      check (uploads == expectedUpload && writes == expectedWrites) "Unexpected directional writes"

-- B queues Y and knows Z from storage. A applies Y from the scheduled
-- reply before using the matching TCP opening to recover just Z.
responder :: Aff Unit
responder = do
  let stale = Reconcile.empty
      change = removed "z"
      queued = removed "y"
      fresh = Reconcile.insert change stale
      key n = "12345678-1234-4567-89ab-00000000000" <> show n
  saved <- liftEffect (store [ change ])
  view <- liftEffect (Ref.new stale)
  received <- liftEffect (Ref.new [])
  replies <- AVar.empty
  let session = { local: { clusterId: "test", nodeId: "a" }, current: Ref.read view }
      apply rows = Ref.modify_ (_ <> Array.fromFoldable rows) received
      receive _ bytes _ _ = for_ (toMaybe (Wire.heartbeatCodec.decode bytes)) \msg ->
        void (Signal.tryPut msg replies)
      client port = toAffE (bindUdp { hostname: host, port, socket: { "data": mkEffectFn4 receive } })
  bracket (Tcp.listen host 0 session apply) (liftEffect <<< Tcp.close) \tcp -> do
    port <- liftEffect (Tcp.port tcp)
    let seed = { id: "a", host, port }
    withPeer ((config "b" [ seed ]) { storage = saved.storage }) \b ->
      bracket (client port) (liftEffect <<< closeUdp) \socket -> do
        let probe source sender nonce index changes expected = do
              bytes <- encode Wire.heartbeatCodec
                { clusterId: "test", sender, recipient: "b", nonce, kind: rootCheck index, changes }
              void (liftEffect (send source bytes b.node.port host))
              msg <- waitFor "Missing scheduled reply" replies
              case msg.kind of
                Wire.Checked root | msg.nonce == nonce && root.reverse == expected -> pure msg.changes
                _ -> throwError (error "Unexpected reverse flag or probe nonce")
        -- Unknown ID, wrong source port, and equal roots all decline.
        void (probe socket "c" (key 1) stale [] false)
        bracket (client 0) (liftEffect <<< closeUdp) \other ->
          void (probe other "a" (key 2) stale [] false)
        void (probe socket "a" (key 3) fresh [] false)
        liftEffect do
          Cluster.join b.cluster { id: queued.id, host, port }
          Cluster.remove b.cluster queued.id
        -- With Z already present, the only differing bucket belongs to Y.
        covered <- probe socket "a" (key 4) fresh [] false
        check (covered == [ queued ]) "Declining TCP lost the covering UDP change"
        -- A second ID in Y's bucket can also differ. A must check the
        -- full root after the reply since masking hides both differences.
        let sharesBucket id = Fingerprint.bucket id == Fingerprint.bucket queued.id
            candidates = map (\n -> "other-" <> show n) (Array.range 1 512)
        other <- maybe (throwError (error "Missing shared-bucket fixture")) pure
          (Array.find sharesBucket candidates)
        let masked = Reconcile.insert ((removed other) { revision = 1.0 }) fresh
        hidden <- probe socket "a" (key 5) masked [] false
        check (hidden == [ queued ]) "A masked bucket triggered a reverse connection"
        Tcp.withInvitation tcp b.node (key 6) \invitation -> do
          changes <- probe socket "a" (key 6) stale [] true
          check (changes == [ queued ]) "Reverse reply skipped queued gossip"
          liftEffect (Ref.write (Reconcile.insert queued stale) view)
          complete <- Tcp.awaitReverse invitation (\incoming -> incoming.run apply)
          writes <- liftEffect (Ref.read received)
          check (complete && writes == [ change ]) "TCP did not repair just the remaining difference"
        -- The check itself cannot authorize a new callback address.
        let contact = { id: "c", host, port, revision: 1.0, removed: false }
        changes <- probe socket "c" (key 7) (Reconcile.insert contact stale) [ contact ] false
        check (Array.elem contact changes) "Skipped the probe's changes before checking the callback"

-- Simulate a fingerprint collision without changing either Merkle root.
-- The responder must decline the callback and the caller must repair
-- the difference over a direct connection.
collision :: Aff Unit
collision = do
  let change = removed "z"
      fresh = Reconcile.insert change Reconcile.empty
      matching = fresh { fingerprint = Reconcile.empty.fingerprint }
      local = { clusterId: "test", nodeId: "b" }
      ignore = const (pure unit)
  saved <- liftEffect (store [])
  queue <- liftEffect (Ref.new Gossip.empty)
  callbacksStarted <- liftEffect (Ref.new 0)
  direct <- liftEffect (Ref.new 0)
  let prepare _ _ = pure (Just (liftEffect (Ref.modify_ (_ + 1) callbacksStarted)))
      session = { local, current: Ref.modify_ (_ + 1) direct $> fresh }
  bracket (Tcp.listen host 0 session ignore) (liftEffect <<< Tcp.close) \tcp -> do
    port <- liftEffect (Tcp.port tcp)
    let server = Udp.listen host port { local, current: pure matching } queue ignore (Just prepare)
        opts = (config "a" [ { id: "b", host, port } ]) { storage = saved.storage }
    bracket server (liftEffect <<< Udp.close) \_ -> withPeer opts \a -> do
      Cluster.gossip a.cluster
      reversed <- liftEffect (Ref.read callbacksStarted)
      calls <- liftEffect (Ref.read direct)
      writes <- liftEffect saved.writes
      check (reversed == 0 && calls == 1 && writes == [ [ change ] ])
        "Matching fingerprints suppressed full-root repair or caused a reverse dial"

-- Hold callbacks open while replaying scheduled checks. The same nonce
-- reuses the pending callback, and a failed callback frees its slot.
callbacks :: Aff Unit
callbacks = do
  gate <- AVar.empty
  starts <- liftEffect (Ref.new 0)
  let shared = removed "y"
      caller = Reconcile.insert shared Reconcile.empty
  queue <- liftEffect (Ref.new (Gossip.enqueue [ shared ] Gossip.empty))
  replies <- AVar.empty
  let view = Reconcile.insert (removed "z") caller
      session = { local: { clusterId: "test", nodeId: "b" }, current: pure view }
      prepare _ _ = pure $ Just do
        liftEffect (Ref.modify_ (_ + 1) starts)
        AVar.read gate
        throwError (error "Failed callback")
      receive _ bytes _ _ = for_ (toMaybe (Wire.heartbeatCodec.decode bytes)) \msg ->
        void (Signal.tryPut msg replies)
      client = bindUdp { hostname: host, port: 0, socket: { "data": mkEffectFn4 receive } }
      ignore = const (pure unit)
      root = rootCheck caller
  bracket (Tcp.listen host 0 session ignore) (liftEffect <<< Tcp.close) \tcp -> do
    port <- liftEffect (Tcp.port tcp)
    let server = Udp.listen host port session queue ignore (Just prepare)
    bracket server (liftEffect <<< Udp.close) \_ ->
      bracket (toAffE client) (liftEffect <<< closeUdp) \socket -> do
        let probe id nonce expected = do
              let sender = "peer-" <> show id
              bytes <- encode Wire.heartbeatCodec
                { clusterId: "test", sender, recipient: "b", nonce, kind: root, changes: [] }
              void (liftEffect (send socket bytes port host))
              msg <- waitFor "Missing reply with busy callbacks" replies
              case msg.kind of
                Wire.Checked answer | msg.recipient == sender && msg.nonce == nonce
                  && answer.reverse == expected -> pure unit
                _ -> throwError (error "Incorrect handling of concurrent invitations")
        first <- liftEffect Udp.newNonce
        second <- liftEffect Udp.newNonce
        -- Repeating Y in the reply cannot cover Z's different bucket.
        probe 1 first true
        probe 1 first true
        probe 1 second false
        for_ (Array.range 2 16) \id -> probe id first true
        probe 17 first false
        AVar.put unit gate
        probe 1 second true
        count <- liftEffect (Ref.read starts)
        check (count == 17) "Repeated a callback or leaked a callback slot"

verify :: Aff Unit
verify = do
  responder
  collision
  callbacks
  for_ [ NewerCaller, NewerPeer, EqualSum, Unrelated, Partial, Covered, Overtaken, Unconfirmed, LostReply
       , Dropped, FailedSave, FailedUdpSave, FailedTcpSave, Interrupted ] direction
