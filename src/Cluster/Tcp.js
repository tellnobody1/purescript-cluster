"use strict"

import { createServer, Socket } from "node:net"

export const newServer = accept => () => createServer(accept)
export const bindServer = server => host => port => ready => () => { server.listen(port, host, ready) }
export const onServerError = server => handler => () => { server.on("error", handler) }
export const boundPort = server => () => server.address().port
export const stop = server => () => { server.close() }

export const newSocket = () => new Socket()
export const remoteHost = socket => () => socket.remoteAddress
export const connect = socket => host => port => localAddress => ready => () => {
  socket.connect({ host, port, localAddress: localAddress ?? undefined }, ready)
}
export const onError = socket => handler => () => { socket.on("error", handler) }
export const onClose = socket => handler => () => { socket.once("close", handler) }
export const onReadable = socket => handler => () => { socket.on("readable", handler) }
export const onEnd = socket => handler => () => { socket.once("end", handler) }
export const read = socket => size => () => socket.read(size)
export const buffered = socket => () => socket.readableLength
export const onDrain = socket => handler => () => { socket.once("drain", handler) }
export const write = socket => bytes => () => socket.write(bytes)
export const finish = socket => () => { socket.end() }
export const destroy = socket => () => { socket.destroy() }
export const destroyed = socket => () => socket.destroyed
export const idle = socket => ms => handler => () => { socket.setTimeout(ms, handler) }
export const defer = action => () => { setImmediate(action) }
export const after = ms => action => () => setTimeout(action, ms)
export const cancel = timer => () => clearTimeout(timer)
