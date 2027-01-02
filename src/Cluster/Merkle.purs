module Cluster.Merkle
  ( Tree, Summary, empty, insert, insertTracked, excluding, summary, children, entry, leaf, edge
  , sha256, valid, verify
  , Builder, start, appendEntry, finish
  ) where

import Prelude

import Cluster.Membership (Change, validId)
import Data.Array as Array
import Data.Foldable (foldl)
import Data.List (List(..))
import Data.List as List
import Data.Maybe (Maybe(..))
import Data.Number as Number
import Data.String.CodeUnits as String
import Proto.Encode as Encode
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

foreign import sha256 :: Uint8Array -> Uint8Array

type Summary =
  { prefix :: String, digest :: Uint8Array, count :: Int
  , revision :: Number, removed :: Boolean
  }

-- Branches split at the longest common ID prefix. Cache the binary
-- summary so updates can reuse each untouched sibling's encoding.
data Tree = Tree Summary Uint8Array Contents
data Contents = Empty | Leaf Change | Branch (Array Tree)

summary :: Tree -> Summary
summary (Tree info _ _) = info

children :: Tree -> Array Tree
children (Tree _ _ (Branch nodes)) = nodes
children _ = []

entry :: Tree -> Maybe Change
entry (Tree _ _ (Leaf change)) = Just change
entry _ = Nothing

-- An ID ending at a branch takes the empty edge, before every extension.
edge :: String -> String -> String
edge prefix = String.take 1 <<< String.drop (String.length prefix)

-- Distinct leading bytes for empty, leaf and branch. Strings are length
-- prefixed, integers are varints and every child digest is exactly 32 bytes.
pack :: Summary -> Uint8Array
pack info = Bytes.concatAll
  [ Encode.string info.prefix, Encode.unsignedVarint32 info.count
  , Encode.signedVarint64 info.revision, Encode.boolean info.removed, info.digest
  ]

node :: Summary -> Contents -> Tree
node info = Tree info (pack info)

empty :: Tree
empty = node
  { prefix: "", digest: sha256 (Bytes.fromArray [ 0 ]), count: 0, revision: 0.0, removed: false }
  Empty

leaf :: Change -> Summary
leaf change =
  let digest = sha256 $ Bytes.concatAll
        [ Bytes.fromArray [ 1 ], Encode.string change.id, Encode.string change.host
        , Encode.unsignedVarint32 change.port, Encode.signedVarint64 change.revision, Encode.boolean change.removed
        ]
  in { prefix: change.id, digest, count: 1, revision: change.revision, removed: change.removed }

branchInfo :: String -> Int -> Array Uint8Array -> Summary
branchInfo prefix count parts =
  let digest = sha256 $ Bytes.concatAll ([ Bytes.fromArray [ 2 ], Encode.string prefix ] <> parts)
  in { prefix, digest, count, revision: 0.0, removed: false }

branch :: String -> Array Tree -> Tree
branch prefix nodes =
  let count = foldl (\total child -> total + (summary child).count) 0 nodes
      info = branchInfo prefix count (map (\(Tree _ packed _) -> packed) nodes)
  in node info (Branch nodes)

commonPrefix :: String -> String -> String
commonPrefix a b = String.take (go 0) a
  where
  limit = min (String.length a) (String.length b)
  go i
    | i < limit && String.charAt i a == String.charAt i b = go (i + 1)
    | otherwise = i

-- The caller has already normalized the winning record. Removal is an
-- ordinary leaf replacement, so the tree never needs a deletion pass.
insert :: Change -> Tree -> Tree
insert change = _.tree <<< insertTracked change

-- Expose the two leaf digests from the same path update. This lets the
-- membership fingerprint replace an entry without hashing either row again.
insertTracked :: Change -> Tree -> { tree :: Tree, previous :: Maybe Summary, current :: Summary }
insertTracked change = go
  where
  current = leaf change
  fresh = node current (Leaf change)
  added = { tree: fresh, previous: Nothing, current }
  go (Tree _ _ Empty) = added
  go (Tree info _ (Leaf _)) | info.prefix == change.id = added { previous = Just info }
  go (Tree info _ (Branch nodes))
    | String.take (String.length info.prefix) change.id == info.prefix =
        let key = edge info.prefix change.id
            keyOf child = edge info.prefix (summary child).prefix
            { init, rest } = Array.span (\child -> keyOf child < key) nodes
            rebuild child tail = child { tree = branch info.prefix (init <> Array.cons child.tree tail) }
        in case Array.uncons rest of
             Just { head, tail } | keyOf head == key -> rebuild (go head) tail
             _ -> rebuild added rest
  go old =
    let prefix = (summary old).prefix
        nodes = if change.id < prefix then [ fresh, old ] else [ old, fresh ]
    in added { tree = branch (commonPrefix prefix change.id) nodes }

-- Verify a peer missing one ID by rehashing only its path. Collapse
-- single-child branches as in construction. Never delete a stored row.
excluding :: String -> Tree -> Maybe Summary
excluding id = map summary <<< go
  where
  go tree = case entry tree of
    Just row | row.id == id -> Just empty
    _ -> do
      let parts = children tree
          key = edge (summary tree).prefix
      pos <- Array.findIndex (\child -> key (summary child).prefix == key id) parts
      child <- Array.index parts pos
      reduced <- go child
      updated <- if (summary reduced).count == 0 then Array.deleteAt pos parts
                 else Array.updateAt pos reduced parts
      pure case updated of
        [ only ] -> only
        _ -> branch (summary tree).prefix updated

valid :: Summary -> Boolean
valid info
  | Bytes.length info.digest /= 32 = false
  | info.count == 0 = info == summary empty
  | info.count == 1 = validId info.prefix && between 1.0 4294967295.0 info.revision
      && Number.floor info.revision == info.revision
  | otherwise = info.count > 1 && info.revision == 0.0 && not info.removed
      && String.length info.prefix < 96 && (info.prefix == "" || validId info.prefix)

-- The ID alphabet has 65 characters plus the terminal edge. Subtract
-- counts only after checking the remaining budget to avoid Int overflow.
verify :: Summary -> Array Summary -> Boolean
verify parent parts =
  valid parent && parent.count > 1 && between 2 66 (Array.length parts) &&
    case Array.foldRecM check { previous: Nothing, remaining: parent.count } parts of
      Just { remaining: 0 } -> branchInfo parent.prefix parent.count (map pack parts) == parent
      _ -> false
  where
  check state child =
    let key = edge parent.prefix child.prefix
    in if valid child && between 1 state.remaining child.count
          && String.take (String.length parent.prefix) child.prefix == parent.prefix
          && (key /= "" || child.count == 1) && state.previous < Just key
       then Just { previous: Just key, remaining: state.remaining - child.count }
       else Nothing

-- Sorted incoming IDs can only extend the rightmost path. Reduce closed
-- branches to summaries immediately, retaining no membership records.
type Level = { prefix :: String, siblings :: List Summary }
data Builder = Start | Building Summary (List Level)

start :: Builder
start = Start

close :: Summary -> Level -> Summary
close last level =
  let parts = Array.fromFoldable (List.reverse (Cons last level.siblings))
      count = foldl (\total part -> total + part.count) 0 parts
  in branchInfo level.prefix count (map pack parts)

appendEntry :: Builder -> Change -> Builder
appendEntry Start change = Building (leaf change) Nil
appendEntry (Building last levels) change = Building (leaf change) (push last levels)
  where
  prefix = commonPrefix last.prefix change.id
  push child (Cons level rest)
    | level.prefix == prefix = Cons (level { siblings = Cons child level.siblings }) rest
    | String.length level.prefix > String.length prefix = push (close child level) rest
  push child stack = Cons { prefix, siblings: Cons child Nil } stack

finish :: Builder -> Summary
finish Start = summary empty
finish (Building last levels) = foldl close last levels
