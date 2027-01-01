module Test.Cluster.Loopback (verify) where

import Prelude

import Cluster (Cluster, Node, Reachability(..))
import Cluster as Cluster
import Connect (failure)
import Connect.Http (Request, Response)
import Connect.Server (reject)
import Control.Promise (Promise, fromAff, toAffE)
import Data.Foldable (any, for_)
import Data.Maybe (Maybe(..))
import Effect (Effect)
import Effect.Aff (Aff, bracket, error, throwError)
import Effect.Class (liftEffect)
import Effect.Ref as Ref
import Effect.Uncurried (EffectFn1, mkEffectFn1)

foreign import data Server :: Type
foreign import serve ::
  { hostname :: String, port :: Int, development :: Boolean, fetch :: EffectFn1 Request (Promise Response) }
  -> Effect Server
foreign import port :: Server -> Effect Int
foreign import stop :: Server -> Effect (Promise Unit)
foreign import pathname :: Request -> Effect String

type Peer = { cluster :: Cluster, node :: Node, respond :: Ref.Ref (Request -> Aff Response) }

open :: String -> String -> Array Node -> Effect Cluster
open clusterId nodeId seeds = do
  saved <- Ref.new Nothing
  let storage = { load: Ref.read saved, save: \bytes -> Ref.write (Just bytes) saved }
  Cluster.open { clusterId, nodeId, seeds, storage }

withPeer :: String -> Array Node -> (Peer -> Aff Unit) -> Aff Unit
withPeer id seeds use = do
  cluster <- liftEffect $ open "test" id seeds
  respond <- liftEffect $ Ref.new (Cluster.handle cluster)
  let fetch = mkEffectFn1 \request -> fromAff do
        path <- liftEffect $ pathname request
        if path /= Cluster.path then reject (failure 404 "unimplemented" path)
        else liftEffect (Ref.read respond) >>= \handler -> handler request
      start = serve { hostname: "127.0.0.1", port: 0, development: false, fetch }
  bracket (liftEffect start) (toAffE <<< stop) \server -> do
    bound <- liftEffect $ port server
    use { cluster, node: { id, url: "http://127.0.0.1:" <> show bound }, respond }

expectIds :: Cluster -> Array String -> Aff Unit
expectIds cluster expected = do
  ids <- map _.id <$> liftEffect (Cluster.members cluster)
  unless (ids == expected) $ throwError $ error ("Expected " <> show expected <> ", saw " <> show ids)

expectReachability :: Peer -> Peer -> Reachability -> Aff Unit
expectReachability from to expected = do
  members <- liftEffect $ Cluster.members from.cluster
  unless (any (\m -> m.id == to.node.id && m.reachability == expected) members) $
    throwError $ error ("Unexpected reachability from " <> from.node.id <> " to " <> to.node.id)

discovery :: Aff Unit
discovery = withPeer "a" [] \a -> withPeer "b" [ a.node ] \b -> withPeer "c" [ b.node ] \c -> do
  expectIds b.cluster []
  liftEffect do
    Cluster.join a.cluster a.node
    Cluster.join a.cluster b.node
    Cluster.join c.cluster c.node
  Cluster.gossip b.cluster
  Cluster.gossip c.cluster
  let cycle peer = Cluster.gossip peer.cluster *> Cluster.gossip peer.cluster
      allIds = [ "a", "b", "c" ]
  cycle a
  cycle c
  for_ [ a, b, c ] \peer -> expectIds peer.cluster allIds
  expectReachability c b Reachable

  liftEffect $ Ref.write (\_ -> reject (failure 503 "unavailable" "offline")) b.respond
  cycle a
  expectIds a.cluster allIds
  expectReachability a b Unreachable
  expectReachability c b Reachable
  liftEffect $ Ref.write (Cluster.handle b.cluster) b.respond
  cycle a
  expectReachability a b Reachable

  other <- liftEffect $ open "other" "x" [ a.node ]
  liftEffect $ Cluster.join other { id: "x", url: b.node.url }
  Cluster.gossip other
  expectIds other [ "x" ]
  expectIds a.cluster allIds

  liftEffect $ Cluster.remove a.cluster b.node.id
  Cluster.gossip a.cluster
  expectIds c.cluster [ "a", "c" ]
  -- The removed member still has the old view when it contacts its peers.
  cycle b
  for_ [ a, b, c ] \peer -> expectIds peer.cluster [ "a", "c" ]

-- Interleave local changes with a real response, without timing sleeps.
replacement :: Aff Unit
replacement = withPeer "a" [] \a -> withPeer "b" [ a.node ] \b -> do
  liftEffect do
    Cluster.join a.cluster a.node
    Cluster.join a.cluster b.node
  Cluster.gossip b.cluster
  expectReachability b a Reachable
  liftEffect $ Ref.write (\request -> do
    response <- Cluster.handle a.cluster request
    liftEffect do
      Cluster.remove b.cluster a.node.id
      Cluster.join b.cluster a.node
    pure response) a.respond
  Cluster.gossip b.cluster
  expectReachability b a Unknown
  liftEffect $ Ref.write (Cluster.handle a.cluster) a.respond
  Cluster.gossip b.cluster
  expectReachability b a Reachable

  -- Both peers have removed the only other member. The seed remains
  -- a route for gossip, even though it cannot appear in the member list.
  liftEffect do
    Cluster.remove a.cluster b.node.id
    Cluster.remove b.cluster a.node.id
  Cluster.gossip b.cluster
  expectIds a.cluster []
  expectIds b.cluster []

verify :: Aff Unit
verify = discovery *> replacement
