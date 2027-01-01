module Cluster.Membership
  ( Node, Membership, validId, validUrl, fromChanges, merge, change, nextPeer
  ) where

import Prelude

import Cluster.Wire (Change)
import Control.Alt ((<|>))
import Data.Array as Array
import Data.Either (Either(..))
import Data.Foldable (all)
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..), fromMaybe)
import Data.String (Pattern(..), stripPrefix)
import Data.String.CodeUnits as String
import Data.Tuple (Tuple(..))

type Node = { id :: String, url :: String }

-- Keep one record per stable ID, including explicit removals.
type Membership = Map String Change

validId :: String -> Boolean
validId s = s /= "" && all valid (String.toCharArray s)
  where
  valid c = between 'a' 'z' c || between 'A' 'Z' c || between '0' '9' c
    || c == '-' || c == '_' || c == '.'

foreign import canParse :: String -> Boolean

validUrl :: String -> Boolean
validUrl url =
  case stripPrefix (Pattern "http://") url <|> stripPrefix (Pattern "https://") url of
    Nothing -> false
    Just rest -> canParse url && String.take 1 rest /= "/" && String.takeRight 1 rest /= "/"
      && all allowed (String.toCharArray rest)
  where
  allowed c = between '!' '~' c && c /= '?' && c /= '#' && c /= '@' && c /= '\\'

fromChanges :: Array Change -> Maybe Membership
fromChanges changes =
  let
    table = Map.fromFoldable (map (\entry -> Tuple entry.id entry) changes)
    valid entry = validId entry.id && entry.revision > 0.0 &&
      (if entry.removed then entry.url == "" else validUrl entry.url)
  in
    if all valid changes && Map.size table == Array.length changes then Just table
    else Nothing

-- Independent mutations of one ID can have equal revisions. Removal wins
-- that tie, then URL order breaks ties between simultaneous joins.
merge :: Membership -> Membership -> Membership
merge = Map.unionWith newer
  where
  newer a b
    | a.revision /= b.revision = if a.revision > b.revision then a else b
    | a.removed /= b.removed = if a.removed then a else b
    | a.url > b.url = a
    | otherwise = b

change :: String -> Maybe String -> Membership -> Either String Membership
change id endpoint table
  | not (validId id) = Left "Invalid node ID"
  | not (all validUrl endpoint) = Left "Invalid node URL"
  | otherwise = case Map.lookup id table of
      Just old | old.url == url -> Right table
      Just old | old.revision == 4294967295.0 -> Left "Membership revision exhausted"
      Just old -> update (old.revision + 1.0)
      Nothing -> update 1.0
  where
  url = fromMaybe "" endpoint
  update revision = Right (Map.insert id { id, url, revision, removed: endpoint == Nothing } table)

-- Keep configured seed routes even after mutual removal. They carry gossip only.
-- Rotate by ID, including locally unreachable peers so they can recover.
nextPeer :: String -> Map String Node -> String -> Membership -> Maybe Node
nextPeer self seeds cursor table =
  let
    active entry = if entry.removed then Nothing else Just { id: entry.id, url: entry.url }
    peers = Map.delete self (Map.union (Map.mapMaybe active table) seeds)
  in _.value <$> (Map.lookupGT cursor peers <|> Map.findMin peers)
