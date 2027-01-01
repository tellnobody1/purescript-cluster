module Cluster.Frame (encode, size) where

import Prelude

import Cluster.Sync (maxPayload)
import Data.Either (fromRight)
import Data.Foldable (foldM)
import Data.Maybe (Maybe(..))
import Effect (Effect)
import Effect.Exception (throw)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

-- Four-byte big-endian lengths. Zero terminates one direction of the sync.
encode :: Maybe Uint8Array -> Effect Uint8Array
encode Nothing = pure (Bytes.fromArray [ 0, 0, 0, 0 ])
encode (Just payload) = do
  let n = Bytes.length payload
  unless (between 1 maxPayload n) (throw "Invalid cluster frame size")
  pure $ Bytes.concatAll
    [ Bytes.fromArray [ 0, n / 65536, (n / 256) `mod` 256, n `mod` 256 ], payload ]

size :: Uint8Array -> Effect Int
size header = do
  unless (Bytes.length header == 4) (throw "Incomplete cluster frame length")
  foldM step 0 [ 0, 1, 2, 3 ]
  where
  step prefix i = do
    let n = prefix * 256 + fromRight 255 (Bytes.index header i)
    when (n > maxPayload) (throw "Oversized cluster frame")
    pure n
