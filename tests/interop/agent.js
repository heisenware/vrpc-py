'use strict'

// An agent of vrpc-js, the reference implementation, for the Python client
// to talk to: node agent.js -d <domain> -a <agent> -b <broker>

const EventEmitter = require('events')
const { VrpcAdapter, VrpcAgent } = require('vrpc')

const wait = ms => new Promise(resolve => setTimeout(resolve, ms))

class Calc {
  constructor (value = 0) {
    this._value = value
  }

  add (x) {
    this._value += x
    return this._value
  }

  value () {
    return this._value
  }

  echo (value) {
    return value
  }

  nothing () {}

  fail (message) {
    throw new Error(message)
  }

  async later (value) {
    await wait(10)
    return value
  }

  async failLater (message) {
    await wait(10)
    throw new Error(message)
  }

  callBack (callback, ...args) {
    callback(...args)
  }

  static version () {
    return '1.0'
  }

  static multiply (a, b) {
    return a * b
  }
}

class Signal extends EventEmitter {
  trigger (event, ...args) {
    this.emit(event, ...args)
  }

  count (event) {
    return this.listenerCount(event)
  }
}

VrpcAdapter.register(Calc)
VrpcAdapter.register(Signal)

const agent = VrpcAgent.fromCommandline()
agent.on('error', error => console.error(error.message))
agent.serve()
