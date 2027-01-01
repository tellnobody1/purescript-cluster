module Cluster.Hints (Hints, encode, decode, target) where

import Prelude

import Cluster.Merkle (Summary, Tree)
import Cluster.Merkle as Merkle
import Cluster.Wire as Wire
import Data.Array as Array
import Data.Either (hush)
import Data.Foldable (any, foldl)
import Data.Map as Map
import Data.Maybe (Maybe(..))
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

-- The verified opening levels already give the prefixes and order of
-- every unexpanded parent. Store just the packed digest prefixes per parent.
type Hints = Map.Map String Uint8Array

width :: Int
width = 2

short :: Tree -> Uint8Array
short child = Bytes.slice (Merkle.summary child).digest 0 width

-- Never truncate a level. Check its size before visiting the children.
encode :: Int -> Array Tree -> Uint8Array
encode room parents =
  if Wire.vectorSize required <= room && any useful parents then Bytes.concatAll (Array.concatMap entries parents)
  else Wire.emptyFrame.hints
  where
  required = foldl (\n tree -> n + 1 + width * Array.length (Merkle.children tree)) 0 parents
  useful tree =
    let branches = Array.filter (\child -> (Merkle.summary child).count > 1) (Merkle.children tree)
    in Array.length branches > 1
  entries tree =
    let children = Merkle.children tree
    in Array.cons (Bytes.fromArray [ Array.length children ]) (map short children)

decode :: Uint8Array -> Array Summary -> Maybe Hints
decode bytes parents
  | Bytes.length bytes == 0 = Just Map.empty
  | otherwise = do
      { offset, hints } <- Array.foldRecM read { offset: 0, hints: Map.empty } parents
      if offset == Bytes.length bytes then Just hints else Nothing
  where
  read { offset, hints } parent = do
    count <- hush (Bytes.index bytes offset)
    let end = offset + 1 + width * count
    if between 2 (min 66 parent.count) count && end <= Bytes.length bytes then
      Just { offset: end, hints: Map.insert parent.prefix (Bytes.slice bytes (offset + 1) end) hints }
    else Nothing

-- Narrow speculation only for one aligned branch and one differing
-- internal child. A stale hint can waste a prediction, never prune work.
-- The target counts internal children, whereas the hints cover all edges.
target :: Hints -> Array Tree -> Array Summary -> Int
target hints [ tree ] [ parent ]
  | (Merkle.summary tree).prefix == parent.prefix
  , (Merkle.summary tree).count == parent.count
  , Just bytes <- Map.lookup parent.prefix hints
  , Bytes.length bytes == width * Array.length (Merkle.children tree) =
      let compareChild state child =
            let internal = (Merkle.summary child).count > 1
                index = if internal then state.index + 1 else state.index
                end = state.offset + width
                next selected = Just { offset: end, index, selected }
            in if short child == Bytes.slice bytes state.offset end then next state.selected
               else if internal && state.selected == 0 then next index
               else Nothing
      in case Array.foldRecM compareChild { offset: 0, index: 0, selected: 0 } (Merkle.children tree) of
        Just { selected, index } | index > 1 -> selected
        _ -> 0
target _ _ _ = 0
