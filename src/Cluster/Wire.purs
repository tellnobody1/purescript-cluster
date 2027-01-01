module Cluster.Wire (Change, State, Exchange, stateCodec, gossip) where

import Prelude

import Connect (Method)
import Proto.Message (Message, boolean, field, message, repeated, required, string, uint32)

-- Keep the library usable as a Spago Git dependency without a codegen step.
-- The tests check these codecs against protoc and cluster.proto.
type Change = { id :: String, url :: String, revision :: Number, removed :: Boolean }
type State = { clusterId :: String, nodeId :: String, changes :: Array Change }
type Exchange = { recipient :: String, state :: State }

changeCodec :: Message Change
changeCodec = message $
  (\id url revision removed -> { id, url, revision, removed })
    <$> field "id" _.id (required 1 string)
    <*> field "url" _.url (required 2 string)
    <*> field "revision" _.revision (required 3 uint32)
    <*> field "removed" _.removed (required 4 boolean)

stateCodec :: Message State
stateCodec = message $
  (\clusterId nodeId changes -> { clusterId, nodeId, changes })
    <$> field "cluster_id" _.clusterId (required 1 string)
    <*> field "node_id" _.nodeId (required 2 string)
    <*> field "changes" _.changes (repeated 3 changeCodec)

exchangeCodec :: Message Exchange
exchangeCodec = message $
  (\recipient state -> { recipient, state })
    <$> field "recipient" _.recipient (required 1 string)
    <*> field "state" _.state (required 2 stateCodec)

gossip :: Method Exchange State
gossip = { path: "/cluster.v1.Membership/Gossip", input: exchangeCodec, output: stateCodec }
