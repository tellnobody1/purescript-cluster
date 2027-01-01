module Cluster.Wire
  ( SyncHeader, Branch, SyncBranches, SyncBatch, Heartbeat, Kind(..)
  , syncHeaderCodec, syncBranchesCodec, syncBatchCodec, heartbeatCodec
  ) where

import Prelude

import Cluster.Membership (Change)
import Cluster.Merkle (Summary)
import Data.Nullable (notNull, null)
import Proto.Message (Message, alternative, boolean, byteString, choice, field, int32, message, repeated, required, string, uint32)
import Proto.Uint8Array (Uint8Array)

-- Spago consumers need no codegen step. Tests check the codecs against protoc.
type Branch = { children :: Array Summary }
type SyncHeader =
  { clusterId :: String, sender :: String, recipient :: String
  , root :: Summary, firstLevel :: Branch, next :: Array Branch
  }
type SyncBranches = { current :: Array Branch, next :: Array Branch }
type SyncBatch = { changes :: Array Change }

data Kind = Probe Boolean | Ack Uint8Array

derive instance Eq Kind

type Heartbeat =
  { clusterId :: String, sender :: String, recipient :: String
  , nonce :: String, changes :: Array Change, kind :: Kind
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
  (\clusterId sender recipient root firstLevel next -> { clusterId, sender, recipient, root, firstLevel, next })
    <$> field "cluster_id" _.clusterId (required 1 string)
    <*> field "sender" _.sender (required 2 string)
    <*> field "recipient" _.recipient (required 3 string)
    <*> field "root" _.root (required 4 summaryCodec)
    <*> field "first_level" _.firstLevel (required 5 branchCodec)
    <*> field "next" _.next (required 6 branchGroupCodec)

branchCodec :: Message Branch
branchCodec = message $
  (\children -> { children }) <$> field "children" _.children (repeated 1 summaryCodec)

branchGroupCodec :: Message (Array Branch)
branchGroupCodec = message $ field "branches" identity (repeated 1 branchCodec)

syncBranchesCodec :: Message SyncBranches
syncBranchesCodec = message $
  (\current next -> { current, next })
    <$> field "current" _.current (required 1 branchGroupCodec)
    <*> field "next" _.next (required 2 branchGroupCodec)

syncBatchCodec :: Message SyncBatch
syncBatchCodec = message $
  (\changes -> { changes }) <$> field "changes" _.changes (repeated 1 changeCodec)

heartbeatCodec :: Message Heartbeat
heartbeatCodec = message $
  (\clusterId sender recipient nonce changes kind -> { clusterId, sender, recipient, nonce, changes, kind })
    <$> field "cluster_id" _.clusterId (required 1 string)
    <*> field "sender" _.sender (required 2 string)
    <*> field "recipient" _.recipient (required 3 string)
    <*> field "nonce" _.nonce (required 4 string)
    <*> field "changes" _.changes (repeated 5 changeCodec)
    <*> field "kind" _.kind (choice
      [ alternative "request_root" 6 boolean Probe requestRoot
      , alternative "ack" 7 byteString Ack digest
      ])
  where
  requestRoot (Probe requested) = notNull requested
  requestRoot _ = null
  digest (Ack bytes) = notNull bytes
  digest _ = null
