module Cluster.Expansion (Known, branch, size, expand, verify) where

import Prelude

import Cluster.Merkle (Summary, Tree)
import Cluster.Merkle as Merkle
import Cluster.Wire as Wire
import Data.Array as Array
import Data.Foldable (all, foldl)
import Data.Map as Map
import Data.Tuple (Tuple(..))
import Effect.Aff (Aff, error, throwError)
import Proto.Message (encode)
import Proto.Uint8Array as Bytes

-- A branch prefix is unique within one immutable view. Each side tracks
-- the same disclosed children, even across differently compressed paths.
type Known = Map.Map String (Array Summary)

branch :: Tree -> Wire.Branch
branch tree = { children: map Merkle.summary (Merkle.children tree) }

-- Both required and speculative lists use the same repeated field tag.
-- Their encoded sizes are additive across complete groups.
size :: Array Wire.Branch -> Aff Int
size group = Bytes.length <$> encode Wire.branchGroupCodec group

index :: Array Summary -> Array Wire.Branch -> Known
index parents group = Map.fromFoldable $
  Array.zipWith (\parent b -> Tuple parent.prefix b.children) parents group

-- The mandatory parents have already been budgeted. Expand whole levels
-- breadth-first, never iterating over a wide level's grandchildren if
-- even their 32-byte digests would exceed the remaining space.
expand :: Int -> Array Tree -> Array Wire.Branch -> Aff { speculative :: Array Wire.Branch, known :: Known }
expand room parents group = go (min room Wire.speculativeBudget) parents [] (index (map Merkle.summary parents) group)
  where
  go remaining _ speculative known | remaining <= 0 = pure { speculative, known }
  go remaining level speculative known = do
    let next = Array.filter (\t -> (Merkle.summary t).count > 1) (Array.concatMap Merkle.children level)
        count = foldl (\total t -> total + Array.length (Merkle.children t)) 0 next
        done = pure { speculative, known }
    if Array.null next || count * 32 > remaining then done
    else do
      let branches = map branch next
      bytes <- size branches
      if bytes > remaining then done
      else go (remaining - bytes) next (speculative <> branches)
        (Map.union known (index (map Merkle.summary next) branches))

-- Even matching siblings must prove their children. A nonempty suffix
-- commits the sender to every internal node of the next level, in order.
verify :: Array Summary -> Array Wire.Branch -> Array Wire.Branch -> Aff Known
verify = go Map.empty
  where
  valid parent b
    | parent.count > 1 = Merkle.verify parent b.children
    | otherwise = Merkle.valid parent && Array.null b.children
  go known parents group extra = do
    unless (not (Array.null parents) && Array.length group == Array.length parents
        && all identity (Array.zipWith valid parents group)) $
      throwError (error "Invalid Merkle expansion")
    let disclosed = Map.union known (index parents group)
    if Array.null extra then pure disclosed
    else do
      let next = Array.filter (\s -> s.count > 1) (Array.concatMap _.children group)
          { before, after } = Array.splitAt (Array.length next) extra
      go disclosed next before after
