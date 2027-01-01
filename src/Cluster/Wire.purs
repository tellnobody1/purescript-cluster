module Cluster.Wire
  ( Change, State, SyncHeader, SyncBatch, Heartbeat
  , stateCodec, syncHeaderCodec, syncBatchCodec, heartbeatCodec
  , snapshot, restore
  ) where

import Prelude

import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe)
import Effect (Effect)
import Proto.Message (Message, boolean, byteString, encode, field, int32, message, repeated, required, string, uint32)
import Proto.Uint8Array (Uint8Array)

-- Spago consumers need no codegen step. Tests check the codecs against protoc.
type Change = { id :: String, host :: String, port :: Int, revision :: Number, removed :: Boolean }
type State = { clusterId :: String, nodeId :: String, changes :: Array Change }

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

stateCodec :: Message State
stateCodec = message $
  (\clusterId nodeId changes -> { clusterId, nodeId, changes })
    <$> field "cluster_id" _.clusterId (required 1 string)
    <*> field "node_id" _.nodeId (required 2 string)
    <*> field "changes" _.changes (repeated 3 changeCodec)

-- A truncated State can still decode if it ends between two changes.
foreign import crc32 :: Uint8Array -> Number

snapshotCodec :: Message { state :: Uint8Array, crc32 :: Number }
snapshotCodec = message $
  (\state checksum -> { state, crc32: checksum })
    <$> field "state" _.state (required 1 byteString)
    <*> field "crc32" _.crc32 (required 2 uint32)

snapshot :: Uint8Array -> Effect Uint8Array
snapshot state = encode snapshotCodec { state, crc32: crc32 state }

restore :: Uint8Array -> Maybe Uint8Array
restore bytes = do
  saved <- toMaybe (snapshotCodec.decode bytes)
  if crc32 saved.state == saved.crc32 then Just saved.state else Nothing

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
