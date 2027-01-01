module Test.Cluster.Store (store) where

import Prelude

import Cluster (Change, Storage)
import Data.Array as Array
import Data.Foldable (foldl)
import Data.Map as Map
import Data.Map.Internal (MapIterStep(..), stepAsc, toMapIter)
import Effect (Effect, untilE)
import Effect.Ref as Ref

store :: Array Change -> Effect
  { storage :: Storage, rows :: Effect (Map.Map String Change), writes :: Effect (Array (Array Change)) }
store initial = do
  let upsert rows change = Map.insert change.id change rows
  state <- Ref.new { rows: foldl upsert Map.empty initial, writes: [] }
  let rows = _.rows <$> Ref.read state
      load emit = do
        cursor <- rows >>= Ref.new <<< toMapIter
        untilE $ stepAsc <$> Ref.read cursor >>= case _ of
          IterDone -> pure true
          IterNext _ entry next -> do
            emit entry
            Ref.write next cursor
            pure false
      save changes = Ref.modify_ (\s ->
        { rows: foldl upsert s.rows changes, writes: Array.snoc s.writes changes }) state
  pure { storage: { load, save }, rows, writes: _.writes <$> Ref.read state }
