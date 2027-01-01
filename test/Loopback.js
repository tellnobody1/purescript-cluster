"use strict"

export const bindUdp = options => () => Bun.udpSocket(options)
export const udpPort = socket => () => socket.port
export const closeUdp = socket => () => socket.close()
export const send = socket => bytes => port => host => () => socket.send(bytes, port, host)
