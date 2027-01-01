module Cluster.Sync
  ( Identity, Origin, Stamp, Snapshot, Session, Source, Sink, maxPayload
  , initial, record, session, offer, complete, outgoing, incoming
  ) where

import Prelude

import Cluster.Membership (Change, Membership)
import Cluster.Membership as Membership
import Cluster.Wire as Wire
import Data.Array as Array
import Data.Foldable (all, foldl)
import Data.List (List(..))
import Data.List as List
import Data.Map (Map)
import Data.Map as Map
import Data.Map.Internal (MapIterStep(..), stepAsc, toMapIter)
import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe, toNullable)
import Data.String.CodeUnits as String
import Effect (Effect)
import Effect.Exception (throw)
import Effect.Ref (Ref)
import Effect.Ref as Ref
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)

type Identity = { clusterId :: String, nodeId :: String }
type Origin = { sender :: String, generation :: String }
type Stamp = { entry :: Change, sequence :: Number, origin :: Maybe Origin }
type Snapshot =
  { table :: Membership
  , watermark :: Wire.SyncCursor
  , modified :: Map String Stamp
  }
type Session =
  { local :: Identity
  , current :: Effect Snapshot
  , received :: Ref (Map String Wire.SyncCursor)
  }
type Source = Effect (Maybe Uint8Array)
type Sink =
  { accept :: Uint8Array -> Effect Unit
  , finish :: Effect Unit
  }

-- Restored rows predate every cursor in this generation. Only IDs that
-- changed since startup need an entry in the local sequence index.
initial :: String -> Membership -> Snapshot
initial generation table = { table, watermark: { generation, sequence: 0.0 }, modified: Map.empty }

senderOf :: Wire.SyncHeader -> Origin
senderOf header = { sender: header.sender, generation: header.watermark.generation }

record :: Maybe Wire.SyncHeader -> Snapshot -> Membership.Update -> Effect Snapshot
record source old { table, changes } = do
  let origin = map senderOf source
      stamp acc entry =
        let sequence = acc.sequence + 1.0
        in { sequence, modified: Map.insert entry.id { entry, sequence, origin } acc.modified }
      { sequence, modified } = foldl stamp
        { sequence: old.watermark.sequence, modified: old.modified } changes
  -- Never reuse a sequence if the next integer cannot be encoded exactly.
  if sequence > 9007199254740991.0 then flip initial table <$> Membership.uuid
  else pure { table, watermark: old.watermark { sequence = sequence }, modified }

session :: Identity -> Effect Snapshot -> Effect Session
session local current = do
  received <- Ref.new Map.empty
  pure { local, current, received }

offer :: Session -> String -> Effect { header :: Wire.SyncHeader, snapshot :: Snapshot }
offer context recipient = do
  snapshot <- context.current
  received <- toNullable <<< Map.lookup recipient <$> Ref.read context.received
  let header =
        { clusterId: context.local.clusterId, sender: context.local.nodeId, recipient
        , watermark: snapshot.watermark, received
        }
  pure { header, snapshot }

-- A slower connection cannot rewind a completed cursor or overwrite
-- another generation learned since this handshake.
complete :: Session -> Wire.SyncHeader -> Wire.SyncHeader -> Effect Unit
complete context sent peer = Ref.modify_ (Map.alter advance peer.sender) context.received
  where
  advance current = case current of
    Just known | known.generation == peer.watermark.generation ->
      if known.sequence >= peer.watermark.sequence then current else Just peer.watermark
    _ | current == toMaybe sent.received -> Just peer.watermark
    _ -> current

maxPayload :: Int
maxPayload = 64 * 1024

-- Including tags and lengths, a change costs at most 98 bytes for the ID,
-- 47 for the IP, 4 for port, 6 for revision, 2 for removal and 3 for nesting.
batchSize :: Int
batchSize = maxPayload / 160

-- A matching cursor can skip restored rows and any new records that
-- this exact peer generation supplied. Other peers still need them.
outgoing :: Snapshot -> Wire.SyncHeader -> Effect Source
outgoing snapshot peer = case toMaybe peer.received of
  Just cursor | cursor == snapshot.watermark -> pure (pure Nothing)
  Just cursor
    | cursor.generation == snapshot.watermark.generation
    , cursor.sequence < snapshot.watermark.sequence ->
        let origin = Just (senderOf peer)
            select stamp
              | stamp.sequence > cursor.sequence && stamp.origin /= origin = Just stamp.entry
              | otherwise = Nothing
        in batches snapshot.modified select
  _ -> batches snapshot.table Just

-- Keep an iterator into the immutable table and build one batch per pull.
batches :: forall a. Map String a -> (a -> Maybe Change) -> Effect Source
batches table select = do
  cursor <- Ref.new (toMapIter table)
  let collect remaining iter entries
        | remaining == 0 = { iter, entries }
        | otherwise = case stepAsc iter of
            IterDone -> { iter, entries }
            IterNext _ value next -> case select value of
              Nothing -> collect remaining next entries
              Just entry -> collect (remaining - 1) next (Cons entry entries)
  pure do
    start <- Ref.read cursor
    let batch = collect batchSize start Nil
    Ref.write batch.iter cursor
    case batch.entries of
      Nil -> pure Nothing
      entries -> Just <$> encode Wire.syncBatchCodec { changes: Array.fromFoldable (List.reverse entries) }

-- Validate the whole frame before handing it to storage. Strict ordering
-- across frames requires retaining only the last ID, even for stale rows.
incoming :: Identity -> Maybe String -> (Wire.SyncHeader -> Effect (Effect Unit))
  -> (Wire.SyncHeader -> Membership -> Effect Unit) -> Effect Sink
incoming local expected begin applyBatch = do
  cursor <- Ref.new Nothing
  let
    valid mark = String.length mark.generation == 36 && Membership.validId mark.generation
      && mark.sequence >= 0.0
    insert batch raw = do
      entry <- Membership.normalizeChange raw
      if entry.id <= batch.previous then Nothing
      else Just { previous: entry.id, table: Map.insert entry.id entry batch.table }
    accept bytes = Ref.read cursor >>= case _ of
      Nothing -> case toMaybe (Wire.syncHeaderCodec.decode bytes) of
        Just header@{ clusterId, sender, recipient }
          | clusterId == local.clusterId && recipient == local.nodeId
          , Membership.validId sender && sender /= recipient && all (_ == sender) expected
          , valid header.watermark && all valid (toMaybe header.received) -> do
              onEnd <- begin header
              Ref.write (Just { header, previous: "", onEnd }) cursor
        _ -> throw "Invalid cluster sync header"
      Just state -> case toMaybe (Wire.syncBatchCodec.decode bytes) of
        Just { changes }
          | not (Array.null changes)
          , Just batch <- Array.foldRecM insert { previous: state.previous, table: Map.empty } changes -> do
              applyBatch state.header batch.table
              Ref.write (Just (state { previous = batch.previous })) cursor
        _ -> throw "Invalid cluster sync batch"
    finish = Ref.read cursor >>= case _ of
      Nothing -> throw "Missing cluster sync header"
      Just state -> state.onEnd
  pure { accept, finish }
