module Cluster.Wire
  ( SyncHeader, SyncBatch, Heartbeat
  , syncHeaderCodec, syncBatchCodec, heartbeatCodec
  ) where

import Prelude

import Cluster.Membership (Change)
import Proto.Message (Message, boolean, field, int32, message, repeated, required, string, uint32)

-- Spago consumers need no codegen step. Tests check the codecs against protoc.
type SyncHeader = { clusterId :: String, sender :: String, recipient :: String }
type SyncBatch = { changes :: Array Change }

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

syncHeaderCodec :: Message SyncHeader
syncHeaderCodec = message $
  (\clusterId sender recipient -> { clusterId, sender, recipient })
    <$> field "cluster_id" _.clusterId (required 1 string)
    <*> field "sender" _.sender (required 2 string)
    <*> field "recipient" _.recipient (required 3 string)

syncBatchCodec :: Message SyncBatch
syncBatchCodec = message $
  (\changes -> { changes }) <$> field "changes" _.changes (repeated 1 changeCodec)

heartbeatCodec :: Message Heartbeat
heartbeatCodec = message $
  (\clusterId sender recipient nonce ack changes -> { clusterId, sender, recipient, nonce, ack, changes })
    <$> field "cluster_id" _.clusterId (required 1 string)
    <*> field "sender" _.sender (required 2 string)
    <*> field "recipient" _.recipient (required 3 string)
    <*> field "nonce" _.nonce (required 4 string)
    <*> field "ack" _.ack (required 5 boolean)
    <*> field "changes" _.changes (repeated 6 changeCodec)
