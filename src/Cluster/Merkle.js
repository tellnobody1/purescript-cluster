"use strict"

export const sha256 = bytes => Bun.CryptoHasher.hash("sha256", bytes)
