module Test.Cluster.Store (store) where

import Prelude

import Cluster (Change, Storage)
import Data.Array as Array
import Data.Foldable (foldl)
import Data.Map as Map
import Effect (Effect)
import Effect.Ref as Ref

store :: Array Change -> Effect { storage :: Storage, writes :: Effect (Array (Array Change)) }
store initial = do
  let upsert rows change = Map.insert change.id change rows
  state <- Ref.new { rows: foldl upsert Map.empty initial, writes: [] }
  let load = Array.fromFoldable <<< _.rows <$> Ref.read state
      save changes = Ref.modify_ (\s ->
        { rows: foldl upsert s.rows changes, writes: Array.snoc s.writes changes }) state
  pure { storage: { load, save }, writes: _.writes <$> Ref.read state }
