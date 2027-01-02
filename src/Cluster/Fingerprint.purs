module Cluster.Fingerprint (size, empty, bucket, update, differsOutside) where

import Prelude

import Cluster.Membership (Change)
import Cluster.Merkle (Summary, sha256)
import Data.Either (fromRight)
import Data.Foldable (foldl)
import Data.Int.Bits ((.&.), (.|.), shl, xor)
import Data.Maybe (Maybe, maybe)
import Proto.Encode as Encode
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

-- A single bit per bucket also fits in one Int when masking a UDP reply.
size :: Int
size = 32

empty :: Uint8Array
empty = Bytes.newUint8Array size

foreign import withByte :: Uint8Array -> Int -> Int -> Uint8Array

byte :: Uint8Array -> Int -> Int
byte bytes i = fromRight 0 (Bytes.index bytes i)

-- Hash only the stable ID so a replacement or removal affects one bucket.
bucket :: String -> Int
bucket id = byte (sha256 (Encode.string id)) 0 .&. (size - 1)

update :: Summary -> Maybe Summary -> Uint8Array -> Uint8Array
update current previous bytes =
  let i = bucket current.prefix
      contribution leaf = byte leaf.digest 0
      delta = xor (contribution current) (maybe 0 contribution previous)
  in withByte bytes i (xor (byte bytes i) delta)

-- A mismatch in an untouched bucket survives every change in the reply.
-- Matching bytes cannot establish equality. Only the full roots do that.
differsOutside :: Uint8Array -> Uint8Array -> Array Change -> Boolean
differsOutside local remote changes = go 0
  where
  masked = foldl (\bits row -> bits .|. shl 1 (bucket row.id)) 0 changes
  go i
    | i == size = false
    | (masked .&. shl 1 i) == 0 && byte local i /= byte remote i = true
    | otherwise = go (i + 1)
