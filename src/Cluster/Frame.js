"use strict"

export const allocate = size => () => new Uint8Array(size)
export const copy = buffer => chunk => start => end => offset => () =>
  buffer.set(chunk.subarray(start, end), offset)
export const freeze = buffer => () => buffer
