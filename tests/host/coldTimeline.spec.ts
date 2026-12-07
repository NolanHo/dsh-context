import assert from 'node:assert/strict'
import { describe, test, vi } from 'vitest'
import * as detailShadow from '../../src/host/detailShadow'
import type { DetailShadow } from '../../src/host/detailShadow'
import { createColdTimelineStates } from '../../src/host/coldTimeline'
import { makeColdReadGate } from '../../src/host/coldRead'
import { resolveBounds } from '../../src/host/config'
import { DELTA_ROUTE, watchDeltaChannel } from '../../src/host/delta'
import { FACTS_ROUTE, watchFactsChannel } from '../../src/host/facts'
import { OPEN_GATE, SKIP_GATE, connectionOf, fakeCtx, observationOf, observing, postJson } from './helpers/ctx'
import { assistantMessage, header, userMessage } from './helpers/events'

const BOUNDS = resolveBounds({})

const EVENTS = [
  header(1, { model: 'deepseek-v4-flash', provider: 'deepseek' }),
  userMessage(2, [{ type: 'text', text: 'hi' }], { kind: 'user' }),
  assistantMessage(3, { turn: 1, step: 0, usage: { inputTokens: 10, outputTokens: 5 } }),
]

interface OwnerSpec {
  events?: unknown
  revision?: unknown
  header?: unknown
  persistence?: unknown
}

function ownerCtx(spec: OwnerSpec = {}): ReturnType<typeof fakeCtx> {
  return fakeCtx({
    connection: connectionOf(),
    sessions: { get: () => {} },
    sessionQuery: { observeSession: () => Promise.resolve(observationOf((spec.events ?? EVENTS) as never[], {
      ...(spec.revision === undefined ? {} : { revision: spec.revision }),
      ...(spec.header === undefined ? {} : { header: spec.header }),
    })) },
    ...(spec.persistence === undefined ? {} : { sessionPersistence: spec.persistence }),
  })
}

describe('cold timeline states', () => {

  test('folds once per revision and reuses the same state across reads', async () => {
    const spy = vi.spyOn(detailShadow, 'foldLog')
    const states = createColdTimelineStates(ownerCtx({ revision: 'r1' }).ctx, BOUNDS, { coldReads: OPEN_GATE })
    states.touch()
    const first = await states.stateOf('s1')
    const second = await states.stateOf('s1')
    assert.equal(spy.mock.calls.length, 1, 'the second read reuses the folded state')
    assert.ok(first !== null && second !== null)
    assert.equal(second.state, first.state)
    assert.deepEqual(second.headers, first.headers)
    assert.deepEqual(second.header, undefined)
    spy.mockRestore()
  })

  test('delta serves a state folded by facts through the shared owner', async () => {
    const spy = vi.spyOn(detailShadow, 'foldLog')
    const fake = ownerCtx({ revision: 'r1', header: { id: 's1' } })
    const shared = createColdTimelineStates(fake.ctx, BOUNDS, { coldReads: OPEN_GATE })
    watchFactsChannel(fake.ctx, BOUNDS, { coldStates: shared })
    watchDeltaChannel(
      fake.ctx,
      BOUNDS,
      OPEN_GATE,
      { live: true, retain() {}, stateOf: () => {} },
      { stateOf: async () => null } as unknown as DetailShadow,
      undefined,
      shared,
    )
    const facts = await postJson(fake.routes.get(FACTS_ROUTE)!, FACTS_ROUTE, { sessionId: 's1', parts: ['head'] })
    assert.equal((facts.value as { live: boolean }).live, false)
    const delta = await postJson(fake.routes.get(DELTA_ROUTE)!, DELTA_ROUTE, { sessionId: 's1', seq: 3, baseSeq: 2 })
    assert.equal((delta.value as { added: unknown[] }).added.length, 1)
    assert.equal(spy.mock.calls.length, 1, 'the delta read reuses the facts fold')
    fake.dispose()
    spy.mockRestore()
  })

  test('delta never reuses a cursor-keyed fold but its own fold feeds a later facts read', async () => {
    const spy = vi.spyOn(detailShadow, 'foldLog')
    const fake = ownerCtx({})
    const shared = createColdTimelineStates(fake.ctx, BOUNDS, { coldReads: OPEN_GATE })
    watchFactsChannel(fake.ctx, BOUNDS, { coldStates: shared })
    watchDeltaChannel(
      fake.ctx,
      BOUNDS,
      OPEN_GATE,
      { live: true, retain() {}, stateOf: () => {} },
      { stateOf: async () => null } as unknown as DetailShadow,
      undefined,
      shared,
    )
    await postJson(fake.routes.get(FACTS_ROUTE)!, FACTS_ROUTE, { sessionId: 's1', parts: ['head'] })
    const delta = await postJson(fake.routes.get(DELTA_ROUTE)!, DELTA_ROUTE, { sessionId: 's1', seq: 3, baseSeq: 2 })
    assert.equal((delta.value as { added: unknown[] }).added.length, 1, 'the untrusted fold is refolded for delta')
    await postJson(fake.routes.get(FACTS_ROUTE)!, FACTS_ROUTE, { sessionId: 's1', parts: ['head'] })
    assert.equal(spy.mock.calls.length, 2, 'the delta fold feeds the later facts read')
    fake.dispose()
    spy.mockRestore()
  })

  test('facts reuses a trusted fold authored by delta', async () => {
    const spy = vi.spyOn(detailShadow, 'foldLog')
    const fake = ownerCtx({ revision: 'r1' })
    const shared = createColdTimelineStates(fake.ctx, BOUNDS, { coldReads: OPEN_GATE })
    watchFactsChannel(fake.ctx, BOUNDS, { coldStates: shared })
    watchDeltaChannel(
      fake.ctx,
      BOUNDS,
      OPEN_GATE,
      { live: true, retain() {}, stateOf: () => {} },
      { stateOf: async () => null } as unknown as DetailShadow,
      undefined,
      shared,
    )
    await postJson(fake.routes.get(DELTA_ROUTE)!, DELTA_ROUTE, { sessionId: 's1', seq: 3, baseSeq: 2 })
    const facts = await postJson(fake.routes.get(FACTS_ROUTE)!, FACTS_ROUTE, { sessionId: 's1', parts: ['head'] })
    assert.equal((facts.value as { live: boolean }).live, false)
    assert.equal(spy.mock.calls.length, 1, 'the trusted delta fold serves the facts read')
    fake.dispose()
    spy.mockRestore()
  })

  test('a revision change refolds and the new revision reuses', async () => {
    const spy = vi.spyOn(detailShadow, 'foldLog')
    let revision = 'r1'
    const fake = fakeCtx({
      connection: connectionOf(),
      sessionQuery: { observeSession: () => Promise.resolve(observationOf(EVENTS as never[], { revision })) },
      sessionPersistence: { id: 'p1' },
    })
    const states = createColdTimelineStates(fake.ctx, BOUNDS, { coldReads: OPEN_GATE })
    await states.stateOf('s1')
    revision = 'r2'
    await states.stateOf('s1')
    await states.stateOf('s1')
    assert.equal(spy.mock.calls.length, 2, 'the new revision folds once and reuses')
    spy.mockRestore()
  })

  test('a persistence identity change refolds the same revision', async () => {
    const spy = vi.spyOn(detailShadow, 'foldLog')
    let persistence: unknown = { id: 'p1' }
    const fake = fakeCtx({
      connection: connectionOf(),
      sessionQuery: { observeSession: () => Promise.resolve(observationOf(EVENTS as never[], { revision: 'r1' })) },
    }, { serviceGetters: { sessionPersistence: () => persistence } })
    const states = createColdTimelineStates(fake.ctx, BOUNDS, { coldReads: OPEN_GATE })
    await states.stateOf('s1')
    persistence = { id: 'p2' }
    await states.stateOf('s1')
    assert.equal(spy.mock.calls.length, 2, 'a rebound persistence service invalidates the fold')
    spy.mockRestore()
  })

  test('trusted-only reads refuse cursor-keyed entries', async () => {
    const spy = vi.spyOn(detailShadow, 'foldLog')
    const states = createColdTimelineStates(ownerCtx({}).ctx, BOUNDS, { coldReads: OPEN_GATE })
    await states.stateOf('s1')
    await states.stateOf('s1', { trustedOnly: true })
    assert.equal(spy.mock.calls.length, 2, 'a cursor-keyed fold is not trusted for delta')
    spy.mockRestore()
  })

  test('returns null without an observation face, for a bad log, or when the gate refuses', async () => {
    const noQuery = createColdTimelineStates(fakeCtx({ connection: connectionOf() }).ctx, BOUNDS)
    assert.equal(await noQuery.stateOf('s1'), null)

    const spy = vi.spyOn(detailShadow, 'foldLog')
    const badLog = createColdTimelineStates(ownerCtx({ events: 'x' }).ctx, BOUNDS, { coldReads: OPEN_GATE })
    assert.equal(await badLog.stateOf('s1'), null)
    assert.equal(spy.mock.calls.length, 0)

    let observed = 0
    const gated = fakeCtx({
      connection: connectionOf(),
      sessionQuery: { observeSession: () => {
        observed += 1
        return Promise.resolve(observationOf(EVENTS as never[], { revision: 'r1' }))
      } },
    })
    const skipped = createColdTimelineStates(gated.ctx, BOUNDS, { coldReads: SKIP_GATE })
    assert.equal(await skipped.stateOf('s1'), null)
    assert.equal(observed, 0, 'a gate skip never touches the log')
    spy.mockRestore()
  })

  test('disposes the observation lease once per read', async () => {
    const observation = observing(EVENTS, { revision: 'r1' })
    const fake = fakeCtx({ connection: connectionOf(), sessionQuery: observation, sessionPersistence: { id: 'p1' } })
    const states = createColdTimelineStates(fake.ctx, BOUNDS, { coldReads: OPEN_GATE })
    await states.stateOf('s1')
    await states.stateOf('s1')
    assert.equal(observation.disposeCount(), 2, 'every read releases its own lease')
  })

  test('evicts the oldest state beyond the bound and refolds it on the next read', async () => {
    const spy = vi.spyOn(detailShadow, 'foldLog')
    const states = createColdTimelineStates(ownerCtx({ revision: 'r1' }).ctx, BOUNDS, { coldReads: OPEN_GATE })
    for (const id of ['a', 'b', 'c', 'd', 'e']) await states.stateOf(id)
    assert.equal(spy.mock.calls.length, 5)
    await states.stateOf('a')
    assert.equal(spy.mock.calls.length, 6, 'the evicted oldest entry refolds')
    spy.mockRestore()
  })

  test('an idle sweep drops the cached fold and the next read refolds', async () => {
    const spy = vi.spyOn(detailShadow, 'foldLog')
    const states = createColdTimelineStates(ownerCtx({ revision: 'r1' }).ctx, BOUNDS, { coldReads: OPEN_GATE, idleSweepMs: 10 })
    await states.stateOf('s1')
    await new Promise(resolve => setTimeout(resolve, 30))
    await states.stateOf('s1')
    assert.equal(spy.mock.calls.length, 2, 'the swept cache refolds')
    spy.mockRestore()
  })

  test('reuses a warm cache hit via sessionPersistence.stat without calling observeSession', async () => {
    let observeCalls = 0
    let statCalls = 0
    let currentRevision = 'r1'
    let statHeader: Record<string, unknown> | undefined = { id: 's1', cwd: '/proj' }
    const fake = fakeCtx({
      connection: connectionOf(),
      sessionQuery: {
        observeSession: () => {
          observeCalls += 1
          return Promise.resolve(observationOf(EVENTS as never[], { revision: currentRevision, header: { id: 's1', cwd: '/orig' } }))
        },
      },
      sessionPersistence: {
        id: 'p-stat',
        stat: async (_id: string, opts?: { signal?: AbortSignal }) => {
          statCalls += 1
          assert.ok(opts === undefined || opts.signal instanceof AbortSignal)
          return { revision: currentRevision, ...(statHeader === undefined ? {} : { header: statHeader }) }
        },
      },
    })
    const states = createColdTimelineStates(fake.ctx, BOUNDS, { coldReads: OPEN_GATE })

    const first = await states.stateOf('s1')
    assert.equal(observeCalls, 1)
    assert.equal(statCalls, 0)
    assert.deepEqual(first?.header, { id: 's1', cwd: '/orig' })

    const ac = new AbortController()
    const second = await states.stateOf('s1', { signal: ac.signal })
    assert.equal(observeCalls, 1, 'warm stat hit skips observeSession')
    assert.equal(statCalls, 1)
    assert.equal(second?.state, first?.state)
    assert.deepEqual(second?.header, { id: 's1', cwd: '/proj' })

    statHeader = undefined
    const third = await states.stateOf('s1')
    assert.equal(observeCalls, 1)
    assert.deepEqual(third?.header, { id: 's1', cwd: '/orig' })

    currentRevision = 'r2'
    const fourth = await states.stateOf('s1')
    assert.equal(observeCalls, 2, 'revision mismatch refolds via observeSession')
    assert.ok(fourth !== null)
    fake.dispose()
  })

  test('falls back to observeSession when stat returns no revision, throws, or aborts', async () => {
    let observeCalls = 0
    let statMode: 'empty' | 'throw' | 'abort' = 'empty'
    const ac = new AbortController()
    const fake = fakeCtx({
      connection: connectionOf(),
      sessionQuery: {
        observeSession: () => {
          observeCalls += 1
          return Promise.resolve(observationOf(EVENTS as never[], { revision: 'r1' }))
        },
      },
      sessionPersistence: {
        id: 'p-fallback',
        stat: async () => {
          if (statMode === 'throw') throw new Error('stat failed')
          if (statMode === 'abort') {
            ac.abort()
            return { revision: 'r1' }
          }
          return {}
        },
      },
    })
    const states = createColdTimelineStates(fake.ctx, BOUNDS, { coldReads: OPEN_GATE })
    await states.stateOf('s1')
    assert.equal(observeCalls, 1)

    statMode = 'empty'
    await states.stateOf('s1')
    assert.equal(observeCalls, 2)

    statMode = 'throw'
    await states.stateOf('s1')
    assert.equal(observeCalls, 3)

    statMode = 'abort'
    assert.equal(await states.stateOf('s1', { signal: ac.signal }), null)
    assert.equal(observeCalls, 3, 'abort during stat skips observeSession')
    fake.dispose()
  })

  test('coalesces concurrent cold reads and isolates single-waiter aborts', async () => {
    let observeCalls = 0
    let releaseObserve!: () => void
    const observeGate = new Promise<void>((resolve) => { releaseObserve = resolve })
    const fake = fakeCtx({
      connection: connectionOf(),
      sessionQuery: {
        observeSession: async () => {
          observeCalls += 1
          await observeGate
          return observationOf(EVENTS as never[], { revision: 'r1' })
        },
      },
      sessionPersistence: { id: 'p-coalesce' },
    })
    const states = createColdTimelineStates(fake.ctx, BOUNDS, { coldReads: OPEN_GATE })

    const ac1 = new AbortController()
    const ac2 = new AbortController()
    const p1 = states.stateOf('s1', { signal: ac1.signal })
    const p2 = states.stateOf('s1', { signal: ac2.signal })
    const p3 = states.stateOf('s1')

    ac1.abort()
    assert.equal(await p1, null, 'aborted waiter settles immediately')

    releaseObserve()
    const [r2, r3] = await Promise.all([p2, p3])
    assert.equal(observeCalls, 1, 'concurrent callers share one observeSession call')
    assert.ok(r2 !== null && r3 !== null)
    assert.equal(r2.state, r3.state)
    fake.dispose()
  })

  test('cancels queued, observing, and folding cold reads when all waiters abort or ctx disposes', async () => {
    const preAborted = new AbortController()
    preAborted.abort()
    const gate = makeColdReadGate(() => ({ used: 100, limit: 1000 }))
    let observeCalls = 0
    let mode: 'reject' | 'resolve-aborted' | 'fold' = 'reject'
    const bigEvents = Array.from({ length: 1_200 }, (_, i) =>
      userMessage(i + 1, [{ type: 'text', text: 'x' }], { kind: 'user' }),
    )
    const fake = fakeCtx({
      connection: connectionOf(),
      sessionQuery: {
        observeSession: (_id: string, opts?: { signal?: AbortSignal }) => {
          observeCalls += 1
          if (mode === 'fold') return Promise.resolve(observationOf(bigEvents as never[], { revision: 'r-big' }))
          return new Promise((resolve, reject) => {
            opts?.signal?.addEventListener('abort', () => {
              if (mode === 'reject') reject(new Error('aborted'))
              else resolve(observationOf(EVENTS as never[], { revision: 'r-aborted' }))
            }, { once: true })
          })
        },
      },
      sessionPersistence: { id: 'p-abort' },
    })
    const states = createColdTimelineStates(fake.ctx, BOUNDS, { coldReads: gate })

    assert.equal(await states.stateOf('s0', { signal: preAborted.signal }), null)
    assert.equal(observeCalls, 0)

    mode = 'reject'
    const acReject = new AbortController()
    const pReject = states.stateOf('s1', { signal: acReject.signal })
    await new Promise(resolve => setTimeout(resolve, 5))
    acReject.abort()
    mode = 'fold'
    const pFresh = states.stateOf('s1')
    assert.equal(await pReject, null)
    assert.ok(await pFresh !== null, 'a caller arriving right after an abort starts a fresh read')

    mode = 'resolve-aborted'
    const acResolve = new AbortController()
    const pResolve = states.stateOf('s2', { signal: acResolve.signal })
    await new Promise(resolve => setTimeout(resolve, 5))
    acResolve.abort()
    assert.equal(await pResolve, null)
    await new Promise(resolve => setTimeout(resolve, 10))

    mode = 'fold'
    const acFold = new AbortController()
    const origFoldLog = detailShadow.foldLog
    const foldSpy = vi.spyOn(detailShadow, 'foldLog').mockImplementationOnce(async (ev, b, aborted) => {
      acFold.abort()
      return await origFoldLog(ev, b, aborted)
    })
    const pFold = states.stateOf('s3', { signal: acFold.signal })
    assert.equal(await pFold, null)
    foldSpy.mockRestore()
    await new Promise(resolve => setTimeout(resolve, 20))
    const callsBeforeRetry = observeCalls
    const retry = await states.stateOf('s3')
    assert.ok(retry !== null)
    assert.equal(observeCalls, callsBeforeRetry + 1, 'aborted fold was never cached')

    mode = 'reject'
    const pDispose = states.stateOf('s4')
    await new Promise(resolve => setTimeout(resolve, 5))
    fake.dispose()
    assert.equal(await pDispose, null, 'disposing ctx aborts active inflight reads')
  })

  test('propagates non-abort observeSession errors to signaled and unsignaled callers', async () => {
    const fake = fakeCtx({
      connection: connectionOf(),
      sessionQuery: {
        observeSession: () => Promise.reject(new Error('boom')),
      },
      sessionPersistence: { id: 'p-err' },
    })
    const states = createColdTimelineStates(fake.ctx, BOUNDS, { coldReads: OPEN_GATE })
    const ac = new AbortController()
    const p1 = states.stateOf('s1', { signal: ac.signal })
    const p2 = states.stateOf('s1')
    await assert.rejects(p1, /boom/)
    await assert.rejects(p2, /boom/)
    fake.dispose()
  })
})
