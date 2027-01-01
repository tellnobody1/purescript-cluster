module Cluster.Wire
  ( SyncCursor, SyncHeader, SyncBatch, Heartbeat
  , syncHeaderCodec, syncBatchCodec, heartbeatCodec
  ) where

import Prelude

import Cluster.Membership (Change)
import Data.Nullable (Nullable)
import Proto.Message (Message, boolean, field, int32, int64, message, optional, repeated, required, string, uint32)

-- Spago consumers need no codegen step. Tests check the codecs against protoc.
type SyncCursor = { generation :: String, sequence :: Number }
type SyncHeader =
  { clusterId :: String, sender :: String, recipient :: String
  , watermark :: SyncCursor, received :: Nullable SyncCursor
  }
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

syncCursorCodec :: Message SyncCursor
syncCursorCodec = message $
  (\generation sequence -> { generation, sequence })
    <$> field "generation" _.generation (required 1 string)
    <*> field "sequence" _.sequence (required 2 int64)

syncHeaderCodec :: Message SyncHeader
syncHeaderCodec = message $
  (\clusterId sender recipient watermark received -> { clusterId, sender, recipient, watermark, received })
    <$> field "cluster_id" _.clusterId (required 1 string)
    <*> field "sender" _.sender (required 2 string)
    <*> field "recipient" _.recipient (required 3 string)
    <*> field "watermark" _.watermark (required 4 syncCursorCodec)
    <*> field "received" _.received (optional 5 syncCursorCodec)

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
