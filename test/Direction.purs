module Test.Cluster.Direction (verify) where

import Prelude

import Cluster as Cluster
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
import Data.Map as Map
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

data Scenario = NewerCaller | NewerPeer | EqualSum | Covered | Overtaken | Dropped | FailedSave | Interrupted

derive instance Eq Scenario

waitFor :: forall a. String -> Signal.AVar a -> Aff a
waitFor reason box = do
  result <- parOneOf [ Just <$> AVar.take box, delay (Milliseconds 2000.0) $> Nothing ]
  maybe (throwError (error reason)) pure result

-- B offers a callback on its scheduled reply. Count ordinary TCP
-- connections separately from callbacks to distinguish the two routes.
direction :: Scenario -> Aff Unit
direction scenario = do
  let bidirectional = scenario == Interrupted || scenario == Overtaken
      fresh = (removed "z") { revision = if bidirectional then 3.0 else 2.0 }
      extra = (removed "y") { revision = 1.0 }
      stale = fresh { revision = 1.0 }
      live = fresh { removed = false, host = host, port = 7946 }
      before = case scenario of
        NewerCaller -> fresh
        EqualSum -> live
        _ -> stale
      remote = if scenario == NewerCaller then stale else fresh
      ticket = "12345678-1234-4567-89ab-000000000001"
      wrong = "12345678-1234-4567-89ab-000000000002"
      -- The extra tombstone puts the two sums on opposite sides of 2^32.
      shared = (removed "x") { revision = 4294967294.0 }
      index = Reconcile.insert remote (Reconcile.insert shared Reconcile.empty)
      local = { clusterId: "test", nodeId: "b" }
      expectReverse = Array.elem scenario [ NewerPeer, Dropped, FailedSave, Interrupted ]
      failure = "directional save failed"
  saved <- liftEffect (store ([ shared, before ] <> if bidirectional then [ extra ] else []))
  calls <- liftEffect (Ref.new 0)
  incoming <- liftEffect (Ref.new [])
  interrupted <- liftEffect (Ref.new [])
  checks <- liftEffect (Ref.new [])
  invitations <- liftEffect (Ref.new [])
  done <- AVar.empty
  let receiveBatch rows = Ref.modify_ (_ <> Array.fromFoldable rows) incoming
      -- A saves Z and returns Y. Drop the connection before B can
      -- acknowledge Y. A must retry directly without saving Z twice.
      reverseBatch rows =
        if scenario == Interrupted then
          Ref.write (Array.fromFoldable rows) interrupted *> throw "Interrupted after handoff"
        else receiveBatch rows
      session = { local, current: Ref.modify_ (_ + 1) calls $> index }
      reply = Wire.Checked { digest: (Merkle.summary index.tree).digest, sum: index.sum, ticket }
      receive socket bytes port addr = for_ (toMaybe (Wire.heartbeatCodec.decode bytes)) \msg ->
        case msg.kind of
          Wire.Check _ -> do
            Ref.modify_ (flip Array.snoc msg.nonce) checks
            raw <- encode Wire.heartbeatCodec
              { clusterId: "test", sender: "b", recipient: "a", nonce: msg.nonce, kind: reply
              -- Overtaken leaves A ahead after the ACK, with Y still to send.
              , changes: if scenario == Covered || scenario == Overtaken then [ fresh ] else []
              }
            void (send socket raw port addr)
          Wire.Reverse token -> do
            Ref.modify_ (flip Array.snoc { nonce: msg.nonce, token, changes: msg.changes }) invitations
            let callback key = Tcp.requestWithTicket host key { id: "a", host: addr, port }
                  { local, current: pure index } reverseBatch
            unless (scenario == Dropped) $ runAff_ (\result -> void (Signal.tryPut result done)) do
              -- A stray callback cannot claim B's pending invitation.
              when (scenario == NewerPeer) do
                stray <- attempt (callback wrong)
                check (isLeft stray) "Accepted a reverse connection with the wrong ticket"
              callback token
          _ -> pure unit
      save rows = if scenario == FailedSave then throw failure else saved.storage.save rows
  bracket (Tcp.listen host 0 session receiveBatch) (liftEffect <<< Tcp.close) \tcp -> do
    port <- liftEffect (Tcp.port tcp)
    let start = bindUdp { hostname: host, port, socket: { "data": mkEffectFn4 receive } }
        opts = (config "a" [ { id: "b", host, port } ]) { storage = saved.storage { save = save } }
    bracket (toAffE start) (liftEffect <<< closeUdp) \_ -> withPeer opts \a -> do
      tick <- attempt (Cluster.gossip a.cluster)
      if scenario == FailedSave then
        check (either ((_ == failure) <<< message) (const false) tick) "Lost a reverse storage failure"
      else either throwError pure tick
      nonces <- liftEffect (Ref.read checks)
      sent <- liftEffect (Ref.read invitations)
      let expected nonce = { nonce, token: ticket, changes: [] }
      check (Array.length nonces == 1 && sent == (if expectReverse then map expected nonces else []))
        "Unexpected reverse invitation or incorrect correlation"
      when (expectReverse && scenario /= Dropped) do
        result <- waitFor "Missing reverse completion" done
        check (isRight result == (scenario == NewerPeer)) "Incorrect persistence acknowledgment on reverse TCP"
      when (scenario == Interrupted) do
        attempted <- liftEffect (Ref.read interrupted)
        check (attempted == [ extra ]) "Callback failed before claiming the invitation"
        replay <- attempt (Tcp.requestWithTicket host ticket a.node { local, current: pure index } receiveBatch)
        check (isLeft replay) "Accepted a late callback after direct retry"
      count <- liftEffect (Ref.read calls)
      let forward = Array.elem scenario [ NewerCaller, EqualSum, Overtaken, Dropped, Interrupted ]
      check (count == (if forward then 1 else 0)) "Unexpected ordinary TCP connection"
      uploads <- liftEffect (Ref.read incoming)
      writes <- liftEffect saved.writes
      let download = scenario /= NewerCaller && scenario /= FailedSave
          expectedUpload
            | scenario == NewerCaller = [ fresh ]
            | bidirectional = [ extra ]
            | otherwise = []
      check (uploads == expectedUpload
        && writes == (if download then [ [ fresh ] ] else [])) "Unexpected directional writes"

-- An ordinary probe on each sending socket gives us a reply after the
-- preceding loopback datagrams, without depending on a timing delay.
tickets :: Aff Unit
tickets = do
  let stale = Reconcile.empty
      fresh = Reconcile.insert (removed "z") stale
      session nodeId index = { local: { clusterId: "test", nodeId }, current: pure index }
      nonce = "12345678-1234-4567-89ab-000000000004"
  current <- liftEffect (Ref.new fresh)
  queue <- liftEffect (Ref.new Gossip.empty)
  calls <- liftEffect (Ref.new [])
  merged <- liftEffect (Ref.new Map.empty)
  replies <- AVar.empty
  let server = (session "b" fresh) { current = Ref.read current }
      callback peer ticket = do
        liftEffect (Ref.modify_ (flip Array.snoc { peer, ticket }) calls)
        throwError (error "Simulated callback failure")
      receive _ bytes _ _ = for_ (toMaybe (Wire.heartbeatCodec.decode bytes)) \msg ->
        void (Signal.tryPut msg.kind replies)
      next = waitFor "Missing UDP reply" replies
      merge rows = Ref.modify_ (Map.union rows) merged
  bracket (Tcp.listen host 0 server merge) (liftEffect <<< Tcp.close) \tcp -> do
    port <- liftEffect (Tcp.port tcp)
    let b = { id: "b", host, port }
        udp = Udp.listen host port server queue merge (Just callback)
        other = Udp.listen host 0 (session "a" stale) queue (const (pure unit)) Nothing
        client = bindUdp { hostname: host, port: 0, socket: { "data": mkEffectFn4 receive } }
    bracket udp (liftEffect <<< Udp.close) \_ -> bracket (toAffE client) (liftEffect <<< closeUdp) \socket -> do
      let emit key kind changes = do
            bytes <- encode Wire.heartbeatCodec
              { clusterId: "test", sender: "a", recipient: "b", nonce: key, kind, changes }
            void (liftEffect (send socket bytes port host))
          drain = do
            emit nonce Wire.Probe []
            reply <- next
            check (reply == Wire.Ack) "Unexpected reply to an ordinary probe"
      emit nonce (Wire.Check { digest: (Merkle.summary stale.tree).digest, sum: stale.sum }) []
      ticket <- next >>= case _ of
        Wire.Checked root | root.ticket /= "" && root.sum == fresh.sum -> pure root.ticket
        _ -> throwError (error "Higher revision sum did not issue a reverse ticket")
      bracket other (liftEffect <<< Udp.close) \sender -> do
        sent <- liftEffect (Udp.invite sender b nonce ticket)
        probe <- Udp.probe sender b false
        check (sent && map _.root probe.reply == Just Nothing) "Failed to send wrong-source invitation"
      let invite = Wire.Reverse ticket
      emit "12345678-1234-4567-89ab-000000000005" invite []
      emit nonce invite [ removed "invalid" ]
      drain
      invalid <- liftEffect (Ref.read calls)
      changed <- liftEffect (Ref.read merged)
      check (Array.null invalid && Map.isEmpty changed) "An invalid invitation triggered a callback or a merge"
      emit nonce invite []
      emit nonce invite []
      drain
      accepted <- liftEffect (Ref.read calls)
      check (map _.ticket accepted == [ ticket ] && map (_.peer >>> _.id) accepted == [ "a" ])
        "Expected one callback for a single-use invitation"
      -- Every failed callback must release its slot, including when the
      -- other side of the race waits indefinitely for listener shutdown.
      bracket other (liftEffect <<< Udp.close) \sender -> do
        for_ (Array.range 1 17) \_ -> do
          probe <- Udp.probe sender b true
          case probe.reply of
            Just { root: Just root, nonce: key } | root.ticket /= "" ->
              void (liftEffect (Udp.invite sender b key root.ticket))
            _ -> throwError (error "Missing offer after failed callback")
        -- Replacing the peer invalidates an unclaimed offer, even when
        -- the old endpoint still has the correct nonce and ticket.
        last <- Udp.probe sender b true
        case last.reply of
          Just { root: Just root, nonce: key } | root.ticket /= "" -> do
            liftEffect (Ref.write (Reconcile.insert (removed "a") fresh) current)
            void (liftEffect (Udp.invite sender b key root.ticket))
          _ -> throwError (error "Missing offer before peer replacement")
        void (Udp.probe sender b false)
      allCalls <- liftEffect (Ref.read calls)
      check (Array.length allCalls == 18) "Leaked callback slots or called back a replaced peer"

verify :: Aff Unit
verify = do
  tickets
  for_ [ NewerCaller, NewerPeer, EqualSum, Covered, Overtaken, Dropped, FailedSave, Interrupted ] direction
