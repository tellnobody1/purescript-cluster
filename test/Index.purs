module Test.Cluster.Index (indexTree) where

import Cluster.Merkle as Merkle
import Cluster.Reconcile as Reconcile
import Data.Foldable (foldl)
import Data.Maybe (Maybe(..))

-- Small protocol fixtures describe individual Merkle branches directly.
indexTree :: Merkle.Tree -> Reconcile.Index
indexTree = collect Reconcile.empty
  where
  collect index tree = case Merkle.entry tree of
    Just row -> Reconcile.insert row index
    Nothing -> foldl collect index (Merkle.children tree)
