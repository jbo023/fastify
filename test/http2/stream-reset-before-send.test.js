'use strict'

const { test } = require('node:test')
const http2 = require('node:http2')
const fs = require('node:fs')
const { once } = require('node:events')
const { Readable, Stream } = require('node:stream')
const split = require('split2')
const Fastify = require('../..')
const { getServerUrl } = require('../helper')

// The client resets the stream while the handler is still preparing the
// payload, e.g. @fastify/static opening a file. The payload is sent after the
// response has closed and must be released.
async function sendAfterReset (t, createPayload, options) {
  const fastify = Fastify({ http2: true, ...options })
  const started = Promise.withResolvers()

  fastify.get('/', async (request, reply) => {
    started.resolve()
    const stream = reply.raw.stream
    if (!stream.closed) await once(stream, 'close')
    return reply.send(createPayload())
  })

  await fastify.listen({ port: 0 })
  const session = http2.connect(getServerUrl(fastify))
  t.after(() => {
    session.close()
    return fastify.close()
  })

  const req = session.request({ ':path': '/' })
  req.on('error', () => {})
  await started.promise
  req.close(http2.constants.NGHTTP2_CANCEL)
}

test('http2 destroys a stream sent after the stream was reset', { timeout: 5000 }, async (t) => {
  const released = Promise.withResolvers()
  await sendAfterReset(t, () => new Readable({ read () {} }).on('close', released.resolve))
  await released.promise
})

test('http2 closes a stream without destroy() sent after the stream was reset', { timeout: 5000 }, async (t) => {
  const released = Promise.withResolvers()
  await sendAfterReset(t, () => Object.assign(new Stream(), {
    close (cb) {
      released.resolve()
      cb()
    }
  }))
  await released.promise
})

test('http2 cancels a web stream sent after the stream was reset', { timeout: 5000 }, async (t) => {
  const released = Promise.withResolvers()
  await sendAfterReset(t, () => new ReadableStream({ pull () {}, cancel: released.resolve }))
  await released.promise
})

test('http2 cancels a Response body sent after the stream was reset', { timeout: 5000 }, async (t) => {
  const released = Promise.withResolvers()
  await sendAfterReset(t, () => new Response(new ReadableStream({ pull () {}, cancel: released.resolve })))
  await released.promise
})

test('http2 logs the error of a released stream payload', { timeout: 5000 }, async (t) => {
  const logged = Promise.withResolvers()
  const logStream = split(JSON.parse).on('data', (line) => {
    if (line.err?.code === 'ENOENT') logged.resolve(line)
  })

  // opening the file fails after the stream was released
  await sendAfterReset(t, () => fs.createReadStream('does-not-exist'), {
    logger: { level: 'warn', stream: logStream }
  })

  const line = await logged.promise
  t.assert.strictEqual(line.msg, 'response terminated with an error with headers already sent')
})
