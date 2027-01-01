module Cluster.Expansion (Known, branch, offer, select, size, expand, verify) where

import Prelude

import Cluster.Membership (Membership, normalizeChange)
import Cluster.Merkle (Summary, Tree)
import Cluster.Merkle as Merkle
import Cluster.Wire as Wire
import Data.Array as Array
import Data.Foldable (all, foldl)
import Data.List (List(..))
import Data.List as List
import Data.Map as Map
import Data.Maybe (Maybe(..), maybe)
import Data.Nullable (toMaybe)
import Data.Traversable (mapAccumL, traverse)
import Data.Tuple (Tuple(..))
import Effect.Aff (Aff, error, throwError)
import Proto.Message (encode)
import Proto.Uint8Array as Bytes

-- Disclosed branches and candidate leaves belong to one immutable view.
-- Only a difference found by the comparison can consume a candidate.
type Known = { branches :: Map.Map String (Array Summary), leaves :: Membership }

branch :: Tree -> Wire.Branch
branch tree = { children: map Merkle.summary (Merkle.children tree), leaves: [] }

-- Each repeated field includes its own tag and length. Compare the actual
-- encodings so even long IPv6 endpoints and varint boundaries cost exactly
-- what will be sent. Preserve ID order within both lists.
offer :: Int -> Tree -> { accum :: Int, value :: Wire.Branch }
offer budget tree
  | budget <= 0 = { accum: budget, value: branch tree }
  | otherwise =
      let { remaining, children, leaves } = foldl choose
            { remaining: budget, children: Nil, leaves: Nil } (Merkle.children tree)
          ordered :: forall a. List a -> Array a
          ordered xs = Array.fromFoldable (List.reverse xs)
      in { accum: remaining, value: { children: ordered children, leaves: ordered leaves } }
  where
  bytes b = Bytes.length <$> toMaybe (Wire.branchCodec.encode b)
  choose state child =
    let info = Merkle.summary child
    in case Merkle.entry child of
      Just row
        | state.remaining > 0
        , Just cost <- bytes { leaves: [ row ], children: [] }
        , cost <= state.remaining
        , Just digest <- bytes { children: [ info ], leaves: [] }
        , cost < digest ->
            state { remaining = state.remaining - cost, leaves = Cons row state.leaves }
      _ -> state { children = Cons info state.children }

select :: Int -> Array Tree -> { accum :: Int, value :: Array Wire.Branch }
select = mapAccumL offer

size :: Array Wire.Branch -> Aff Int
size group = Bytes.length <$> encode Wire.branchGroupCodec group

empty :: Known
empty = { branches: Map.empty, leaves: Map.empty }

index :: Known -> Array Summary -> Array (Array Summary) -> Array Wire.Branch -> Known
index known parents children group =
  let branches = Array.zipWith (\parent parts -> Tuple parent.prefix parts) parents children
      insert table row = Map.insert row.id row table
  in { branches: Map.union known.branches (Map.fromFoldable branches)
     , leaves: foldl insert known.leaves (Array.concatMap _.leaves group)
     }

-- The mandatory inline fields have been charged already. Every additional
-- level is charged once as a whole, including any leaves it contains.
expand :: Int -> Array Tree -> Array Wire.Branch -> Aff { speculative :: Array Wire.Branch, known :: Known }
expand room parents group = go room parents [] (remember empty parents group)
  where
  remember known trees = index known (map Merkle.summary trees) (map (map Merkle.summary <<< Merkle.children) trees)
  go remaining _ speculative known | remaining <= 0 = pure { speculative, known }
  go remaining level speculative known = do
    let next = Array.filter (\t -> (Merkle.summary t).count > 1) (Array.concatMap Merkle.children level)
        count = foldl (\total t -> total + Array.length (Merkle.children t)) 0 next
        done = pure { speculative, known }
    -- Even a one-character tombstone needs 13 bytes with its field wrapper.
    if Array.null next || count * 13 > remaining then done
    else do
      let branches = (select remaining next).value
      bytes <- size branches
      if bytes > remaining then done
      else go (remaining - bytes) next (speculative <> branches) (remember known next branches)

-- Merge without sorting. An out-of-order entry or repeated edge in either
-- list must still fail the ordered Merkle verification.
reconstruct :: Wire.Branch -> Maybe (Array Summary)
reconstruct { children, leaves }
  | Array.length children + Array.length leaves > 66 = Nothing
  | Array.null leaves = Just children
  | otherwise = do
      hashes <- traverse hash leaves
      pure (Array.fromFoldable (merge (List.fromFoldable children) (List.fromFoldable hashes)))
  where
  hash row
    | normalizeChange row == Just row = Just (Merkle.leaf row)
    | otherwise = Nothing
  merge Nil ys = ys
  merge xs Nil = xs
  merge xs@(Cons x xt) ys@(Cons y yt)
    | x.prefix < y.prefix = Cons x (merge xt ys)
    | otherwise = Cons y (merge xs yt)

-- Even matching siblings must prove their children. A nonempty suffix
-- commits the sender to every internal node of the next level, in order.
verify :: Array Summary -> Array Wire.Branch -> Array Wire.Branch -> Aff Known
verify = go empty
  where
  valid parent children
    | parent.count > 1 = Merkle.verify parent children
    | otherwise = Merkle.valid parent && Array.null children
  invalid :: forall a. Aff a
  invalid = throwError (error "Invalid Merkle expansion")
  go known parents group extra = do
    when (Array.null parents || Array.length group /= Array.length parents) invalid
    children <- maybe invalid pure (traverse reconstruct group)
    unless (all identity (Array.zipWith valid parents children)) invalid
    let disclosed = index known parents children group
    if Array.null extra then pure disclosed
    else do
      let next = Array.filter (\s -> s.count > 1) (Array.concat children)
          { before, after } = Array.splitAt (Array.length next) extra
      go disclosed next before after
