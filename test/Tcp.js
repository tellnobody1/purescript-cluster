"use strict"

export const connect = options => () => Bun.connect(options)
export const write = socket => bytes => () => socket.write(bytes)
export const end = socket => () => { socket.end() }
export const terminate = socket => () => socket.terminate()
