"use strict"

import { isIP } from "node:net"

export const family = isIP
export const hostname = url => new URL(url).hostname
export const uuid = () => crypto.randomUUID()
