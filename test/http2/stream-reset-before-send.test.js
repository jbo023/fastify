'use strict'

const { test } = require('node:test')
const http2 = require('node:http2')
const fs = require('node:fs')
const path = require('node:path')
const { once } = require('node:events')
const { Readable } = require('node:stream')
const Fastify = require('../..')
const { getServerUrl } = require('../helper')

// The client resets the stream while the handler is still preparing the
// payload, e.g. @fastify/static opening a file. The payload is sent after the
// response has closed and must be released.
async function sendAfterReset (t, createPayload) {
  const fastify = Fastify({ http2: true })
  t.after(() => fastify.close())

  let handlerStarted
  const started = new Promise((resolve) => { handlerStarted = resolve })

  fastify.get('/', async (request, reply) => {
    handlerStarted()
    const stream = reply.raw.stream
    if (!stream.closed) {
      await once(stream, 'close')
    }
    return reply.send(createPayload())
  })

  await fastify.listen({ port: 0 })

  const session = http2.connect(getServerUrl(fastify))
  session.on('error', () => {})
  t.after(() => session.close())
  const req = session.request({ ':path': '/' })
  req.on('error', () => {})
  await started
  req.close(http2.constants.NGHTTP2_CANCEL)
}

test('destroys a stream payload sent after the http2 stream was reset', { timeout: 5000 }, async (t) => {
  let payload
  let closed
  const close = new Promise((resolve) => { closed = resolve })

  await sendAfterReset(t, () => {
    payload = new Readable({ read () {} })
    payload.on('close', closed)
    return payload
  })

  await close
  t.assert.strictEqual(payload.destroyed, true)
})

test('does not crash when a discarded stream payload errors', { timeout: 5000 }, async (t) => {
  let payload
  let closed
  const close = new Promise((resolve) => { closed = resolve })

  await sendAfterReset(t, () => {
    // opening the file fails after the stream was already destroyed
    payload = fs.createReadStream(path.join(__dirname, 'does-not-exist'))
    payload.on('close', closed)
    return payload
  })

  await close
  t.assert.strictEqual(payload.destroyed, true)
})

test('cancels a web stream payload sent after the http2 stream was reset', { timeout: 5000 }, async (t) => {
  let cancelled = false
  let onCancel
  const cancel = new Promise((resolve) => { onCancel = resolve })

  await sendAfterReset(t, () => new ReadableStream({
    pull () {},
    cancel () {
      cancelled = true
      onCancel()
    }
  }))

  await cancel
  t.assert.strictEqual(cancelled, true)
})
