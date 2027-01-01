module Cluster.Wire
  ( Change, State, Exchange, Heartbeat
  , stateCodec, exchangeCodec, heartbeatCodec
  ) where

import Prelude

import Proto.Message (Message, boolean, field, int32, message, repeated, required, string, uint32)

-- Spago consumers need no codegen step. Tests check the codecs against protoc.
type Change = { id :: String, host :: String, port :: Int, revision :: Number, removed :: Boolean }
type State = { clusterId :: String, nodeId :: String, changes :: Array Change }
type Exchange = { recipient :: String, state :: State }
type Heartbeat =
  { clusterId :: String, sender :: String, recipient :: String
  , nonce :: String, ack :: Boolean, changes :: Array Change
  }

changeCodec :: Message Change
changeCodec = message $
  (\id host port revision removed -> { id, host, port, revision, removed })
    <$> field "id" _.id (required 1 string)
    <*> field "host" _.host (required 2 string)
    <*> field "port" _.port (required 3 int32)
    <*> field "revision" _.revision (required 4 uint32)
    <*> field "removed" _.removed (required 5 boolean)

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

heartbeatCodec :: Message Heartbeat
heartbeatCodec = message $
  (\clusterId sender recipient nonce ack changes -> { clusterId, sender, recipient, nonce, ack, changes })
    <$> field "cluster_id" _.clusterId (required 1 string)
    <*> field "sender" _.sender (required 2 string)
    <*> field "recipient" _.recipient (required 3 string)
    <*> field "nonce" _.nonce (required 4 string)
    <*> field "ack" _.ack (required 5 boolean)
    <*> field "changes" _.changes (repeated 6 changeCodec)
