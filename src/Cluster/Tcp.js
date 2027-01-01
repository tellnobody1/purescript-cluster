"use strict"

import { Socket } from "node:net"

export const allocate = size => () => new Uint8Array(size)
export const copy = buffer => chunk => offset => () => buffer.set(chunk, offset)
export const freeze = buffer => () => buffer
export const after = ms => action => () => setTimeout(action, ms)
export const cancel = timer => () => clearTimeout(timer)

export const bindTcp = options => () => Bun.listen(options)
export const port = listener => () => listener.port
export const close = listener => () => listener.stop(true)
export const attach = socket => session => () => { socket.data = session }
export const session = socket => () => socket.data
export const terminate = socket => () => socket.terminate()
export const finish = socket => bytes => () => socket.end(bytes)

export const newClient = () => new Socket()
export const onError = socket => handler => () => { socket.on("error", handler) }
export const onClose = socket => handler => () => { socket.on("close", handler) }
export const onData = socket => handler => () => { socket.on("data", handler) }
export const connect = socket => host => port => handler => () => { socket.connect(port, host, handler) }
export const write = socket => bytes => () => { socket.write(bytes) }
export const destroy = socket => () => { socket.destroy() }
