'use strict'

// A client of vrpc-js, the reference implementation, that does what it is
// told on its standard input, one JSON object per line:
//
//   { "id": 1, "op": "create", "options": { "className": "Calc" } }
//
// and answers on its standard output: { "id": 1, "result": ... } or
// { "id": 1, "error": "<message>" }. An argument { "function": "<name>" }
// stands for a function, the same one for the same name; when it is called,
// the client says { "called": "<name>", "args": [...] }.

const readline = require('readline')
const { VrpcClient } = require('vrpc')

let client
const proxies = new Map()
const functions = new Map()

const say = message => process.stdout.write(JSON.stringify(message) + '\n')

function unwrap (args = []) {
  return args.map(arg => {
    if (!arg || typeof arg !== 'object' || typeof arg.function !== 'string') {
      return arg
    }
    const name = arg.function
    if (!functions.has(name)) {
      functions.set(name, (...args) => say({ called: name, args }))
    }
    return functions.get(name)
  })
}

const operations = {
  async connect ({ options }) {
    client = new VrpcClient(options)
    client.on('error', error => say({ error: error.message }))
    await client.connect()
  },
  async create ({ options }) {
    const proxy = await client.create({ ...options, args: unwrap(options.args) })
    proxies.set(proxy.vrpcInstanceId, proxy)
    return proxy.vrpcInstanceId
  },
  async getInstance ({ instance, options }) {
    const proxy = await client.getInstance(instance, options)
    proxies.set(instance, proxy)
    return instance
  },
  call ({ instance, function: name, args }) {
    return proxies.get(instance)[name](...unwrap(args))
  },
  callStatic ({ options }) {
    return client.callStatic({ ...options, args: unwrap(options.args) })
  },
  callAll ({ options }) {
    return client.callAll({ ...options, args: unwrap(options.args) })
  },
  delete ({ instance, options }) {
    return client.delete(instance, options)
  },
  agents () {
    return client.getAvailableAgents()
  },
  classes ({ options }) {
    return client.getAvailableClasses(options)
  },
  instances ({ options }) {
    return client.getAvailableInstances(options)
  },
  memberFunctions ({ options }) {
    return client.getAvailableMemberFunctions(options)
  },
  staticFunctions ({ options }) {
    return client.getAvailableStaticFunctions(options)
  },
  end () {
    return client.end()
  }
}

readline.createInterface({ input: process.stdin }).on('line', async line => {
  const { id, op, ...rest } = JSON.parse(line)
  try {
    const result = await operations[op](rest)
    say({ id, result: result === undefined ? null : result })
  } catch (error) {
    say({ id, error: error.message || String(error) })
  }
})
