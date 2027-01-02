module Cluster.Reconcile
  ( Index, Bucket, empty, restore, insert, update, offer, Repair(..), recover, verifyWinner
  ) where

import Prelude

import Cluster.Fingerprint as Fingerprint
import Cluster.Membership (Change, Membership, Update, insertUnique, normalizeChange)
import Cluster.Merkle (Summary, Tree)
import Cluster.Merkle as Merkle
import Cluster.RevisionSum as RevisionSum
import Cluster.Wire as Wire
import Control.Alternative (guard)
import Data.Array as Array
import Data.Either (fromRight)
import Data.Foldable (foldl)
import Data.Int as Int
import Data.Int.Bits (xor)
import Data.Map as Map
import Data.Maybe (Maybe(..), maybe)
import Data.Nullable (toMaybe)
import Data.Number as Number
import Data.Traversable (traverse)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

-- One immutable view of the table and its indexes. A change replaces at
-- most two buckets. The Merkle tree remains authoritative if an encoding
-- cannot fit the fixed width.
type Bucket = Array Int
type Index =
  { table :: Membership, tree :: Tree, buckets :: Maybe (Array Bucket)
  , sum :: RevisionSum.Sum, fingerprint :: Uint8Array
  }

blank :: Bucket
blank = Array.replicate Wire.bucketWidth 0

empty :: Index
empty =
  { table: Map.empty, tree: Merkle.empty
  , buckets: Just (Array.replicate Wire.bucketCount blank)
  , sum: RevisionSum.zero
  , fingerprint: Fingerprint.empty
  }

-- Reduce the unsigned revision before converting it to a signed Int.
slot :: Change -> Int
slot row = Int.floor (Number.remainder row.revision (Int.toNumber Wire.bucketCount))

-- Canonical Change bytes prefixed by a one-byte length and padded with
-- zeros. Applying the same record twice restores the original bucket.
toggle :: Change -> Bucket -> Maybe Bucket
toggle row bucket = do
  bytes <- toMaybe (Wire.changeCodec.encode row)
  let size = Bytes.length bytes
      combine 0 old = xor old size
      combine i old | i <= size = xor old (fromRight 0 (Bytes.index bytes (i - 1)))
      combine _ old = old
  guard (size < Wire.bucketWidth)
  pure (Array.mapWithIndex combine bucket)

changeBucket :: Change -> Array Bucket -> Maybe (Array Bucket)
changeBucket row buckets = do
  let i = slot row
  before <- Array.index buckets i
  after <- toggle row before
  Array.updateAt i after buckets

-- During streaming startup a validated ID is new. There is no previous
-- record to look up or remove from the accumulators.
restore :: Change -> Index -> Maybe { entry :: Change, index :: Index }
restore raw old = do
  { entry, table } <- insertUnique old.table raw
  let inserted = Merkle.insertTracked entry old.tree
      index =
        { table, tree: inserted.tree
        , buckets: old.buckets >>= changeBucket entry
        , sum: RevisionSum.add entry.revision old.sum
        , fingerprint: Fingerprint.update inserted.current inserted.previous old.fingerprint
        }
  pure { entry, index }

-- Updates from membership contain at most one winning change per ID.
update :: Update -> Index -> Index
update { table, changes } old = foldl replace (old { table = table }) changes
  where
  replace index row =
    let prior = Map.lookup row.id old.table
        inserted = Merkle.insertTracked row index.tree
        delta = row.revision - maybe 0.0 _.revision prior
        without = case prior of
          Nothing -> index.buckets
          Just previous -> index.buckets >>= changeBucket previous
    in index
         { tree = inserted.tree
         , buckets = without >>= changeBucket row
         , sum = RevisionSum.add delta index.sum
         , fingerprint = Fingerprint.update inserted.current inserted.previous index.fingerprint
         }

insert :: Change -> Index -> Index
insert row index = update { table: Map.insert row.id row index.table, changes: [ row ] } index

offer :: Int -> Index -> Uint8Array
offer room index
  | room < Wire.bucketSize = Wire.emptyFrame.buckets
  | otherwise = maybe Wire.emptyFrame.buckets (Bytes.fromArray <<< Array.concat) index.buckets

-- A nonzero difference must reproduce a canonical record in its own
-- slot, including the length and every padding byte. Even then it is
-- only a candidate until the complete remote root has been reproduced.
differences :: Int -> Uint8Array -> Array Bucket -> Maybe (Array Change)
differences expected remote buckets = do
  let changed = Array.catMaybes (Array.mapWithIndex delta buckets)
  guard (Array.length changed == expected)
  traverse decode changed
  where
  delta i bucket =
    let offset = i * Wire.bucketWidth
        combine j old = xor old (fromRight 0 (Bytes.index remote (offset + j)))
        bytes = Array.mapWithIndex combine bucket
    in if bytes == blank then Nothing else Just { i, bytes }
  decode { i, bytes } = do
    size <- Array.head bytes
    guard (between 1 (Wire.bucketWidth - 1) size)
    row <- toMaybe (Wire.changeCodec.decode (Bytes.fromArray (Array.slice 1 (size + 1) bytes)))
    guard (slot row == i && normalizeChange row == Just row && toggle row bytes == Just blank)
    pure row

data Repair = Receive Change Tree | Send Change

-- One missing member gives one candidate. A replacement in different
-- slots gives two versions of the same ID, one exactly matching our view.
-- Any ambiguity, including a same-slot replacement, uses normal proofs.
recover :: Index -> Summary -> Uint8Array -> Maybe Repair
recover index remote bytes = do
  let localRoot = Merkle.summary index.tree
      gap = remote.count - localRoot.count
  guard (Bytes.length bytes == Wire.bucketCount * Wire.bucketWidth && localRoot /= remote && between (-1) 1 gap)
  buckets <- index.buckets
  rows <- differences (if gap == 0 then 2 else 1) bytes buckets
  case rows of
    [ row ] -> case Map.lookup row.id index.table of
      Nothing | gap == 1 -> check row Nothing
      Just local | gap < 0 && local == row && Merkle.excluding row.id index.tree == Just remote -> Just (Send row)
      _ -> Nothing
    [ x, y ] | x.id == y.id -> do
      local <- Map.lookup x.id index.table
      if local == x then check y (Just x)
      else if local == y then check x (Just y)
      else Nothing
    _ -> Nothing
  where
  check row previous = do
    let tree = Merkle.insert row index.tree
    guard (Merkle.summary tree == remote)
    pure case previous of
      Just old | old.revision > row.revision -> Send old
      _ -> Receive row tree

-- Independently verify the responder's proposed winner before saving.
verifyWinner :: Index -> Summary -> Change -> Boolean
verifyWinner index remote row =
  normalizeChange row == Just row && newer && Merkle.summary (Merkle.insert row index.tree) == remote
  where
  newer = case Map.lookup row.id index.table of
    Nothing -> true
    Just old -> row.revision > old.revision && slot row /= slot old
