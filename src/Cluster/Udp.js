"use strict"

export const bindUdp = options => () => Bun.udpSocket(options)
export const closeSocket = socket => () => socket.close()
export const send = socket => bytes => port => host => () => socket.send(bytes, port, host)
export const newNonce = () => crypto.randomUUID()
