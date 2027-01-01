module Test.Cluster.Tcp (verify) where

import Prelude

import Cluster.Tcp as Tcp
import Control.Parallel (parOneOf)
import Control.Promise (Promise, toAffE)
import Data.Array as Array
import Data.Foldable (for_)
import Data.Maybe (Maybe(..))
import Effect (Effect)
import Effect.AVar as Signal
import Effect.Aff (Aff, Milliseconds(..), bracket, delay, error, throwError)
import Effect.Aff.AVar as AVar
import Effect.Class (liftEffect)
import Effect.Ref as Ref
import Effect.Uncurried (EffectFn2, mkEffectFn2)
import Proto.Uint8Array (Uint8Array)
import Proto.Uint8Array as Bytes

foreign import data Socket :: Type
foreign import connect ::
  { hostname :: String, port :: Int
  , socket :: { "data" :: EffectFn2 Socket Uint8Array Unit, close :: Effect Unit, error :: Effect Unit }
  } -> Effect (Promise Socket)
foreign import write :: Socket -> Uint8Array -> Effect Int
foreign import end :: Socket -> Effect Unit
foreign import terminate :: Socket -> Effect Unit

host :: String
host = "127.0.0.1"

-- Write short slices on separate event loop turns. Only truncated frames
-- require a FIN before the receiver can determine that bytes are missing.
raw :: Int -> Array (Array Int) -> Boolean -> Aff Uint8Array
raw port chunks sendFin = do
  reply <- liftEffect (Ref.new (Bytes.fromArray []))
  closed <- AVar.empty
  let socket =
        { "data": mkEffectFn2 \_ bytes -> Ref.modify_ (\prev -> Bytes.concatAll [ prev, bytes ]) reply
        , close: void (Signal.tryPut unit closed)
        , error: pure unit
        }
  bracket (toAffE (connect { hostname: host, port, socket })) (liftEffect <<< terminate) \client -> do
    for_ chunks \chunk -> do
      sent <- liftEffect $ write client (Bytes.fromArray chunk)
      unless (sent == Array.length chunk) $ throwError (error "Short test write")
      delay (Milliseconds 5.0)
    when sendFin (liftEffect (end client))
    done <- parOneOf [ AVar.read closed $> true, delay (Milliseconds 2000.0) $> false ]
    unless done $ throwError (error "TCP peer did not close after one frame")
    liftEffect $ Ref.read reply

verify :: Aff Unit
verify = do
  calls <- liftEffect (Ref.new 0)
  let echo bytes = Ref.modify_ (_ + 1) calls $> Just bytes
  bracket (Tcp.listen host 0 echo) (liftEffect <<< Tcp.close) \server -> do
    port <- liftEffect (Tcp.port server)
    split <- raw port [ [ 0 ], [ 0, 0 ], [ 4, 255 ], [ 1, 2, 3 ] ] false
    unless (split == Bytes.fromArray [ 0, 0, 0, 4, 255, 1, 2, 3 ]) $
      throwError (error "Fragmented TCP frame was not reassembled")

    void $ raw port [ [ 0, 0 ] ] true
    void $ raw port [ [ 0, 0, 0, 4, 255 ] ] true
    void $ raw port [ [ 127, 255, 255, 255 ] ] false
    count <- liftEffect (Ref.read calls)
    unless (count == 1) $ throwError (error "Invalid TCP frame reached the handler")

    let large = Bytes.concatAll (Array.replicate 2048 (Bytes.fromArray (Array.range 0 255)))
    response <- Tcp.request host port large
    unless (response == large) $ throwError (error "Large TCP response was corrupted")
