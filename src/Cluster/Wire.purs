module Cluster.Wire
  ( SyncFrame, SyncHeader, Branch, SyncBranches, Heartbeat, Kind(..), Root, RootReply
  , emptyFrame, syncFrameCodec, branchCodec, branchGroupCodec, speculativeBudget, speculativeSize
  , vectorSize, targetSize, heartbeatCodec, changeCodec, bucketCount, bucketWidth, bucketSize
  ) where

import Prelude

import Cluster.Fingerprint as Fingerprint
import Cluster.Membership (Change)
import Cluster.Merkle (Summary)
import Cluster.RevisionSum (Sum)
import Data.Array as Array
import Data.Either (Either(..), note)
import Data.Foldable (all)
import Data.Maybe (Maybe(..), isNothing, maybe)
import Data.Nullable (Nullable, notNull, null, toMaybe, toNullable)
import Proto.Encode as Encode
import Proto.Message (Encoder, Field, Message, alternative, boolean, byteString, choice, field, int32, message, optional, repeated, required, string, uint32)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

-- Spago consumers need no codegen step. Tests check the codecs against protoc.
type Branch = { children :: Array Summary, leaves :: Array Change }
type SyncBranches = { branches :: Array Branch, speculative :: Array Branch }
type SyncHeader =
  { clusterId :: String, sender :: String, recipient :: String
  , root :: Summary, firstLevel :: Branch, nonce :: String
  }
type SyncFrame =
  { header :: Nullable SyncHeader, expansion :: SyncBranches
  , changes :: Array Change, finished :: Boolean
  , hints :: Uint8Array, target :: Int
  , buckets :: Uint8Array, reconciled :: Boolean
  }

emptyFrame :: SyncFrame
emptyFrame =
  { header: null, expansion: { branches: [], speculative: [] }
  , changes: [], finished: false
  , hints: Bytes.fromArray [], target: 0
  , buckets: Bytes.fromArray [], reconciled: false
  }

type Root = { digest :: Uint8Array, sum :: Sum, fingerprint :: Uint8Array }
type RootReply = { digest :: Uint8Array, sum :: Sum, reverse :: Boolean }

data Kind = Probe | Ack | Check Root | Checked RootReply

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

-- A normal singular Protobuf field accepts the last value. Control
-- fields must appear exactly once.
exactlyOnce :: forall a r. Int -> Encoder a r -> Field a
exactlyOnce tag codec = choice [ alternative "" tag codec identity notNull ]

syncHeaderCodec :: Message SyncHeader
syncHeaderCodec = message $
  (\clusterId sender recipient root firstLevel nonce -> { clusterId, sender, recipient, root, firstLevel, nonce })
    <$> field "cluster_id" _.clusterId (required 1 string)
    <*> field "sender" _.sender (required 2 string)
    <*> field "recipient" _.recipient (required 3 string)
    <*> field "root" _.root (required 4 summaryCodec)
    <*> field "first_level" _.firstLevel (required 5 branchCodec)
    <*> field "nonce" _.nonce (exactlyOnce 6 string)

branchCodec :: Message Branch
branchCodec = message $
  (\leaves children -> { children, leaves })
    <$> field "leaves" _.leaves (repeated 1 changeCodec)
    <*> field "children" _.children (repeated 2 summaryCodec)

branchGroupCodec :: Message (Array Branch)
branchGroupCodec = message $ field "branches" identity (repeated 1 branchCodec)

speculativeBudget :: Int
speculativeBudget = 8 * 1024

-- Charge each full field, including its one-byte tag, when in use.
vectorSize :: Int -> Int
vectorSize 0 = 0
vectorSize len = 1 + Bytes.length (Encode.unsignedVarint32 len) + len

bucketCount :: Int
bucketCount = 8

bucketWidth :: Int
bucketWidth = 160

-- The hint and bucket vectors both use a one-byte Protobuf tag.
bucketSize :: Int
bucketSize = vectorSize (bucketCount * bucketWidth)

targetSize :: Int -> Int
targetSize 0 = 0
targetSize target = 1 + Bytes.length (Encode.signedVarint32 target)

-- A repeated field has the same size when collected into one branch.
-- The speculative group already includes its own leaves and wrappers.
speculativeSize :: SyncFrame -> Maybe Int
speculativeSize frame = do
  let first = maybe [] (_.firstLevel >>> _.leaves) (toMaybe frame.header)
      leaves = first <> Array.concatMap _.leaves frame.expansion.branches
  inline <- toMaybe (branchCodec.encode { children: [], leaves })
  extra <- toMaybe (branchGroupCodec.encode frame.expansion.speculative)
  pure (Bytes.length inline + Bytes.length extra + vectorSize (Bytes.length frame.hints)
    + targetSize frame.target + vectorSize (Bytes.length frame.buckets))

-- Check the original length-delimited payload before decoding any of its
-- branches. Re-encoding would lose padding from noncanonical varints.
speculativeCodec :: Message (Array Branch)
speculativeCodec = branchGroupCodec { read = bounded }
  where
  bounded bytes start = do
    { pos, val } <- byteString.read bytes start
    if Bytes.length val > speculativeBudget then Left ""
    else do
      branches <- note "" (toMaybe (branchGroupCodec.decode val))
      pure { pos, val: branches }

syncBranchesCodec :: Message SyncBranches
syncBranchesCodec = message $
  (\branches speculative -> { branches, speculative })
    <$> field "branches" _.branches (repeated 1 branchCodec)
    <*> field "speculative" _.speculative (exactlyOnce 2 speculativeCodec)

frameCodec :: Message SyncFrame
frameCodec = message $
  (\header expansion changes finished hints target buckets reconciled ->
    { header, expansion, changes, finished, hints, target, buckets, reconciled })
    <$> field "header" _.header (optional 1 syncHeaderCodec)
    <*> field "expansion" _.expansion (exactlyOnce 2 syncBranchesCodec)
    <*> field "changes" _.changes (repeated 3 changeCodec)
    <*> field "finished" _.finished (exactlyOnce 4 boolean)
    <*> field "hints" _.hints (exactlyOnce 5 byteString)
    <*> field "target" _.target (exactlyOnce 6 int32)
    <*> field "buckets" _.buckets (exactlyOnce 7 byteString)
    <*> field "reconciled" _.reconciled (exactlyOnce 8 boolean)

-- Small frames fit by construction. For larger ones the raw group check
-- suffices unless there may also be inline records, hints or buckets.
-- In that case require canonical bytes so padding or shadowed fields
-- cannot hide usage from the combined size check.
syncFrameCodec :: Message SyncFrame
syncFrameCodec = frameCodec { decode = checked }
  where
  checked bytes = toNullable do
    frame <- toMaybe (frameCodec.decode bytes)
    let hinted = Bytes.length frame.hints > 0
        targeted = frame.target /= 0
        len = Bytes.length frame.buckets
    if frame.target < 0 || (hinted && targeted) || (len /= 0 && len /= bucketCount * bucketWidth) then Nothing
    else if Bytes.length bytes <= speculativeBudget ||
        (not hinted && not targeted && len == 0 && isNothing (toMaybe frame.header)
          && all (Array.null <<< _.leaves) frame.expansion.branches)
      then Just frame
    else do
      spent <- speculativeSize frame
      if spent > speculativeBudget then Nothing
      else do
        canonical <- toMaybe (frameCodec.encode frame)
        if canonical == bytes then Just frame else Nothing

emptyCodec :: Message {}
emptyCodec = message (pure {})

sumCodec :: Message Sum
sumCodec = message $
  (\high low -> { high, low })
    <$> field "high" _.high (exactlyOnce 1 uint32)
    <*> field "low" _.low (exactlyOnce 2 uint32)

rootCodec :: Message Root
rootCodec = message $
  (\digest sum fingerprint -> { digest, sum, fingerprint })
    <$> field "digest" _.digest (exactlyOnce 1 byteString)
    <*> field "sum" _.sum (exactlyOnce 2 sumCodec)
    <*> field "fingerprint" _.fingerprint (exactlyOnce 3 (byteString { read = readFingerprint }))
  where
  readFingerprint bytes start = do
    parsed <- byteString.read bytes start
    if Bytes.length parsed.val == Fingerprint.size then Right parsed else Left ""

rootReplyCodec :: Message RootReply
rootReplyCodec = message $
  (\digest sum reverse -> { digest, sum, reverse })
    <$> field "digest" _.digest (exactlyOnce 1 byteString)
    <*> field "sum" _.sum (exactlyOnce 2 sumCodec)
    <*> field "reverse" _.reverse (exactlyOnce 3 boolean)

heartbeatCodec :: Message Heartbeat
heartbeatCodec = message $
  (\clusterId sender recipient nonce changes kind -> { clusterId, sender, recipient, nonce, changes, kind })
    <$> field "cluster_id" _.clusterId (required 1 string)
    <*> field "sender" _.sender (required 2 string)
    <*> field "recipient" _.recipient (required 3 string)
    <*> field "nonce" _.nonce (exactlyOnce 4 string)
    <*> field "changes" _.changes (repeated 5 changeCodec)
    <*> field "kind" _.kind (choice
      [ alternative "check" 6 rootCodec Check check
      , alternative "checked" 7 rootReplyCodec Checked checked
      , alternative "probe" 8 emptyCodec (const Probe) probe
      , alternative "ack" 9 emptyCodec (const Ack) ack
      ])
  where
  probe Probe = notNull {}
  probe _ = null
  ack Ack = notNull {}
  ack _ = null
  check (Check root) = notNull root
  check _ = null
  checked (Checked reply) = notNull reply
  checked _ = null
