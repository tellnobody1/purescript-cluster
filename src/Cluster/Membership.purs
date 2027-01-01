module Cluster.Membership
  ( Node, Endpoint, Change, Membership, Update, uuid, validId, validHost, canonicalHost, sameHost, validEndpoint
  , normalizeChange, insertUnique, fromChanges, merge, change, updateContact, nextPeer
  ) where

import Prelude

import Control.Alt ((<|>))
import Data.Array as Array
import Data.Either (Either(..))
import Data.Foldable (all)
import Data.Map (Map)
import Data.Map as Map
import Data.Maybe (Maybe(..), fromMaybe)
import Data.Number as Number
import Data.String (Pattern(..), contains)
import Data.String.CodeUnits as String
import Effect (Effect)

type Node = { id :: String, host :: String, port :: Int }
type Endpoint = { host :: String, port :: Int }
type Change = { id :: String, host :: String, port :: Int, revision :: Number, removed :: Boolean }
type Membership = Map String Change
type Update = { table :: Membership, changes :: Array Change }

-- Bound header and record sizes so every individual change fits a heartbeat.
validId :: String -> Boolean
validId s = between 1 96 (String.length s) && all valid (String.toCharArray s)
  where
  valid c = between 'a' 'z' c || between 'A' 'Z' c || between '0' '9' c
    || c == '-' || c == '_' || c == '.'

foreign import uuid :: Effect String
foreign import family :: String -> Int
foreign import hostname :: String -> String

validHost :: String -> Boolean
validHost host = family host /= 0 && not (contains (Pattern "%") host)

-- URL.hostname normalizes IPv6 and surrounds the address with brackets.
canonicalHost :: String -> String
canonicalHost host
  | family host == 6 && not (contains (Pattern "%") host) =
      String.drop 1 (String.dropRight 1 (hostname ("http://[" <> host <> "]")))
  | otherwise = host

sameHost :: String -> String -> Boolean
sameHost a b = a == b || canonicalHost a == canonicalHost b

validEndpoint :: forall r. { host :: String, port :: Int | r } -> Boolean
validEndpoint node = validHost node.host && between 1 65535 node.port
  && node.host /= "0.0.0.0" && canonicalHost node.host /= "::"

-- Stored revisions must also fit the unsigned 32-bit wire field.
maxRevision :: Number
maxRevision = 4294967295.0

normalizeChange :: Change -> Maybe Change
normalizeChange entry
  | not (validId entry.id && between 1.0 maxRevision entry.revision) = Nothing
  | Number.floor entry.revision /= entry.revision = Nothing
  | entry.removed = if entry.host == "" && entry.port == 0 then Just entry else Nothing
  | validEndpoint entry = Just (entry { host = canonicalHost entry.host })
  | otherwise = Nothing

insertUnique :: Membership -> Change -> Maybe { entry :: Change, table :: Membership }
insertUnique table raw = do
  entry <- normalizeChange raw
  if Map.member entry.id table then Nothing
  else Just { entry, table: Map.insert entry.id entry table }

fromChanges :: Array Change -> Maybe Membership
fromChanges = Array.foldRecM (\table raw -> _.table <$> insertUnique table raw) Map.empty

-- Concurrent changes to one ID can share a revision. Removal wins a tie,
-- then host and port order break ties between simultaneous joins.
wins :: Membership -> Change -> Boolean
wins table entry = case Map.lookup entry.id table of
  Nothing -> true
  Just old
    | entry.revision /= old.revision -> entry.revision > old.revision
    | entry.removed /= old.removed -> entry.removed
    | entry.host /= old.host -> entry.host > old.host
    | otherwise -> entry.port > old.port

merge :: Membership -> Membership -> Update
merge table incoming =
  let winners = Map.filter (wins table) incoming
  in { table: Map.union winners table, changes: Array.fromFoldable winners }

change :: String -> Maybe Endpoint -> Membership -> Either String Update
change id endpoint table
  | not (validId id) = Left "Invalid node ID"
  | not (all validEndpoint endpoint) = Left "Invalid node endpoint"
  | otherwise = case Map.lookup id table of
      Just old | old.host == host && old.port == port -> Right { table, changes: [] }
      Just old | old.revision == maxRevision -> Left "Membership revision exhausted"
      Just old -> update (old.revision + 1.0)
      Nothing -> update 1.0
  where
  { host: rawHost, port } = fromMaybe { host: "", port: 0 } endpoint
  host = canonicalHost rawHost
  update revision =
    let entry = { id, host, port, revision, removed: endpoint == Nothing }
    in Right { table: Map.insert id entry table, changes: [ entry ] }

-- A configured seed remains a contact after mutual removal. Unreachable
-- peers stay in the rotation so a later heartbeat can detect recovery.
updateContact :: String -> Map String Node -> Map String Node -> Change -> Map String Node
updateContact self seeds peers entry
  | entry.id == self = peers
  | entry.removed = Map.alter (const (Map.lookup entry.id seeds)) entry.id peers
  | otherwise = Map.insert entry.id { id: entry.id, host: entry.host, port: entry.port } peers

nextPeer :: String -> Map String Node -> Maybe Node
nextPeer cursor peers = _.value <$> (Map.lookupGT cursor peers <|> Map.findMin peers)
