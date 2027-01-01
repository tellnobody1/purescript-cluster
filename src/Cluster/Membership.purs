module Cluster.Membership
  ( Node, Endpoint, Membership, validId, validHost, sameHost, validEndpoint
  , fromChanges, merge, change, nextPeer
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
import Data.String (Pattern(..), contains)
import Data.String.CodeUnits as String
import Data.Tuple (Tuple(..))

type Node = { id :: String, host :: String, port :: Int }
type Endpoint = { host :: String, port :: Int }
type Membership = Map String Change

-- Bound header and record sizes so every individual change fits a heartbeat.
validId :: String -> Boolean
validId s = between 1 96 (String.length s) && all valid (String.toCharArray s)
  where
  valid c = between 'a' 'z' c || between 'A' 'Z' c || between '0' '9' c
    || c == '-' || c == '_' || c == '.'

foreign import family :: String -> Int
foreign import hostname :: String -> String

validHost :: String -> Boolean
validHost host = family host /= 0 && not (contains (Pattern "%") host)

-- Bun reports IPv6 packet sources in compressed form.
sameHost :: String -> String -> Boolean
sameHost a b = a == b || (ipv6 a && ipv6 b && canonical a == canonical b)
  where
  ipv6 s = family s == 6 && validHost s
  canonical s = hostname ("http://[" <> s <> "]")

validEndpoint :: forall r. { host :: String, port :: Int | r } -> Boolean
validEndpoint node = validHost node.host && between 1 65535 node.port
  && node.host /= "0.0.0.0" && not (sameHost node.host "::")

fromChanges :: Array Change -> Maybe Membership
fromChanges changes =
  let
    table = Map.fromFoldable (map (\entry -> Tuple entry.id entry) changes)
    valid entry = validId entry.id && entry.revision > 0.0 &&
      (if entry.removed then entry.host == "" && entry.port == 0 else validEndpoint entry)
  in
    if all valid changes && Map.size table == Array.length changes then Just table
    else Nothing

-- Concurrent changes to one ID can share a revision. Removal wins a tie,
-- then host and port order break ties between simultaneous joins.
merge :: Membership -> Membership -> Membership
merge = Map.unionWith newer
  where
  newer a b
    | a.revision /= b.revision = if a.revision > b.revision then a else b
    | a.removed /= b.removed = if a.removed then a else b
    | a.host /= b.host = if a.host > b.host then a else b
    | a.port > b.port = a
    | otherwise = b

change :: String -> Maybe Endpoint -> Membership -> Either String Membership
change id endpoint table
  | not (validId id) = Left "Invalid node ID"
  | not (all validEndpoint endpoint) = Left "Invalid node endpoint"
  | otherwise = case Map.lookup id table of
      Just old | old.host == host && old.port == port -> Right table
      Just old | old.revision == 4294967295.0 -> Left "Membership revision exhausted"
      Just old -> update (old.revision + 1.0)
      Nothing -> update 1.0
  where
  { host, port } = fromMaybe { host: "", port: 0 } endpoint
  update revision = Right (Map.insert id { id, host, port, revision, removed: endpoint == Nothing } table)

-- A configured seed remains a contact after mutual removal. Unreachable
-- peers stay in the rotation so a later heartbeat can detect recovery.
nextPeer :: String -> Map String Node -> String -> Membership -> Maybe Node
nextPeer self seeds cursor table =
  let
    active entry = if entry.removed then Nothing else Just { id: entry.id, host: entry.host, port: entry.port }
    peers = Map.delete self (Map.union (Map.mapMaybe active table) seeds)
  in _.value <$> (Map.lookupGT cursor peers <|> Map.findMin peers)
