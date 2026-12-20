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

/** Tells its readings to who registers for them, as protocol 4 has it */
class Sensor {
  constructor (reading = 0) {
    this._reading = reading
    this._emitter = new EventEmitter()
  }

  /**
   * Calls back with every reading, beginning with the current one
   * @param {Function} handler
   * @returns {Registration}
   */
  onReading (handler) {
    this._emitter.on('reading', handler)
    return {
      [Symbol.dispose]: () => this._emitter.off('reading', handler),
      greet: greeting => greeting(this._reading),
      ended: new Promise((resolve, reject) => {
        this._emitter.once('end', resolve)
        this._emitter.once('fail', reject)
      })
    }
  }

  read (reading) {
    this._reading = reading
    this._emitter.emit('reading', reading)
  }

  count () {
    return this._emitter.listenerCount('reading')
  }

  end (reason) {
    this._emitter.emit('end', reason)
  }

  fail (message) {
    this._emitter.emit('fail', new Error(message))
  }
}

VrpcAdapter.register(Calc)
VrpcAdapter.register(Signal)
VrpcAdapter.register(Sensor)

const agent = VrpcAgent.fromCommandline()
agent.on('error', error => console.error(error.message))
agent.serve()
