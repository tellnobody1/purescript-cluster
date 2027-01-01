module Cluster.Wire
  ( SyncHeader, Branch, SyncBranches, SyncBatch, Heartbeat
  , syncHeaderCodec, syncBranchesCodec, syncBatchCodec, heartbeatCodec
  ) where

import Prelude

import Cluster.Membership (Change)
import Cluster.Merkle (Summary)
import Proto.Message (Message, boolean, byteString, field, int32, message, repeated, required, string, uint32)

-- Spago consumers need no codegen step. Tests check the codecs against protoc.
type SyncHeader = { clusterId :: String, sender :: String, recipient :: String, root :: Summary }
type Branch = { children :: Array Summary }
type SyncBranches = { branches :: Array Branch }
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

summaryCodec :: Message Summary
summaryCodec = message $
  (\prefix digest count revision removed -> { prefix, digest, count, revision, removed })
    <$> field "prefix" _.prefix (required 1 string)
    <*> field "digest" _.digest (required 2 byteString)
    <*> field "count" _.count (required 3 int32)
    <*> field "revision" _.revision (required 4 uint32)
    <*> field "removed" _.removed (required 5 boolean)

syncHeaderCodec :: Message SyncHeader
syncHeaderCodec = message $
  (\clusterId sender recipient root -> { clusterId, sender, recipient, root })
    <$> field "cluster_id" _.clusterId (required 1 string)
    <*> field "sender" _.sender (required 2 string)
    <*> field "recipient" _.recipient (required 3 string)
    <*> field "root" _.root (required 4 summaryCodec)

branchCodec :: Message Branch
branchCodec = message $
  (\children -> { children }) <$> field "children" _.children (repeated 1 summaryCodec)

syncBranchesCodec :: Message SyncBranches
syncBranchesCodec = message $
  (\branches -> { branches }) <$> field "branches" _.branches (repeated 1 branchCodec)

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
