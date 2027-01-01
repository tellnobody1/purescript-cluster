module Cluster.Frame (encode, reader) where

import Prelude

import Cluster.Sync (maxPayload)
import Data.Either (fromRight)
import Data.Maybe (Maybe(..))
import Effect (Effect, whileE)
import Effect.Exception (throw)
import Effect.Ref as Ref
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

foreign import data Buffer :: Type
foreign import allocate :: Int -> Effect Buffer
foreign import copy :: Buffer -> Uint8Array -> Int -> Int -> Int -> Effect Unit
foreign import freeze :: Buffer -> Effect Uint8Array

data Stage = Header Int Int | Body Buffer Int Int | Done

-- A chunk can end anywhere or contain many frames. Retain only a partial
-- length or the payload currently being filled, never the socket's buffer.
reader :: (Uint8Array -> Effect Unit) -> Effect Unit -> Effect (Uint8Array -> Effect Unit)
reader accept onEnd = do
  stage <- Ref.new (Header 0 0)
  pure \chunk -> do
    let limit = Bytes.length chunk
    cursor <- Ref.new 0
    whileE ((_ < limit) <$> Ref.read cursor) do
      pos <- Ref.read cursor
      Ref.read stage >>= case _ of
        Done -> throw "Unexpected bytes after cluster stream"
        Header count prefix -> do
          let size = prefix * 256 + fromRight 255 (Bytes.index chunk pos)
          -- Bound every prefix, so even a malformed uint32 cannot overflow Int.
          when (size > maxPayload) (throw "Oversized cluster frame")
          Ref.write (pos + 1) cursor
          if count < 3 then Ref.write (Header (count + 1) size) stage
          else if size == 0 then do
            when (pos + 1 /= limit) (throw "Trailing bytes after cluster stream")
            Ref.write Done stage
            onEnd
          else do
            buffer <- allocate size
            Ref.write (Body buffer size 0) stage
        Body buffer size offset -> do
          let n = min (size - offset) (limit - pos)
          copy buffer chunk pos (pos + n) offset
          Ref.write (pos + n) cursor
          if offset + n < size then Ref.write (Body buffer size (offset + n)) stage
          else do
            Ref.write (Header 0 0) stage
            freeze buffer >>= accept
