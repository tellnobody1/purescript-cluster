module Cluster.Sync (Identity, Source, Sink, maxPayload, outgoing, incoming) where

import Prelude

import Cluster.Membership (Membership)
import Cluster.Membership as Membership
import Cluster.Wire as Wire
import Data.Array as Array
import Data.Foldable (all)
import Data.List (List(..))
import Data.List as List
import Data.Map as Map
import Data.Map.Internal (MapIterStep(..), stepAsc, toMapIter)
import Data.Maybe (Maybe(..))
import Data.Nullable (toMaybe)
import Effect (Effect)
import Effect.Exception (throw)
import Effect.Ref as Ref
import Proto.Message (encode)
import Proto.Uint8Array (Uint8Array)

type Identity = { clusterId :: String, nodeId :: String }
type Source = Effect (Maybe Uint8Array)
type Sink =
  { accept :: Uint8Array -> Effect Unit
  , finish :: Effect { sender :: String, changes :: Membership }
  }

maxPayload :: Int
maxPayload = 64 * 1024

-- Including tags and lengths, a change costs at most 98 bytes for the ID,
-- 47 for the IP, 4 for port, 6 for revision, 2 for removal and 3 for nesting.
batchSize :: Int
batchSize = maxPayload / 160

-- Keep an iterator into the immutable table and build one batch per pull.
outgoing :: Wire.SyncHeader -> Membership -> Effect Source
outgoing header table = do
  cursor <- Ref.new Nothing
  let collect remaining iter entries
        | remaining == 0 = { iter, entries }
        | otherwise = case stepAsc iter of
            IterDone -> { iter, entries }
            IterNext _ entry next -> collect (remaining - 1) next (Cons entry entries)
  pure $ Ref.read cursor >>= case _ of
    Nothing -> do
      Ref.write (Just (toMapIter table)) cursor
      Just <$> encode Wire.syncHeaderCodec header
    Just start -> do
      let batch = collect batchSize start Nil
      Ref.write (Just batch.iter) cursor
      case batch.entries of
        Nil -> pure Nothing
        entries -> Just <$> encode Wire.syncBatchCodec { changes: Array.fromFoldable (List.reverse entries) }

-- Strict ordering catches duplicates even when a losing change was skipped.
-- Only the end marker exposes the staged changes for a single atomic merge.
incoming :: Identity -> Maybe String -> Membership -> Effect Sink
incoming local expected baseline = do
  pending <- Ref.new Nothing
  let
    stage state raw = do
      entry <- Membership.normalizeChange raw
      if entry.id <= state.previous then Nothing
      else
        let changes = if Membership.wins baseline entry
              then Map.insert entry.id entry state.changes
              else state.changes
        in Just (state { previous = entry.id, changes = changes })
    accept bytes = Ref.read pending >>= case _ of
      Nothing -> case toMaybe (Wire.syncHeaderCodec.decode bytes) of
        Just { clusterId, sender, recipient }
          | clusterId == local.clusterId && recipient == local.nodeId
          , Membership.validId sender && sender /= recipient && all (_ == sender) expected ->
              Ref.write (Just { sender, previous: "", changes: Map.empty }) pending
        _ -> throw "Invalid cluster sync header"
      Just state -> case toMaybe (Wire.syncBatchCodec.decode bytes) of
        Just { changes }
          | not (Array.null changes)
          , Just next <- Array.foldRecM stage state changes -> Ref.write (Just next) pending
        _ -> throw "Invalid cluster sync batch"
    finish = Ref.read pending >>= case _ of
      Nothing -> throw "Missing cluster sync header"
      Just { sender, changes } -> pure { sender, changes }
  pure { accept, finish }
