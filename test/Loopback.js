"use strict"

export const serve = options => () => Bun.serve(options)
export const port = server => () => server.port
export const stop = server => () => server.stop(true)
export const pathname = request => () => new URL(request.url).pathname
