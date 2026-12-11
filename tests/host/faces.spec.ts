import assert from 'node:assert/strict'
import { describe, test } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { cachedSnapshotOf, cachedSnapshotReaderOf, liveSnapshotOf } from '../../src/host/faces'
import { SNAPSHOT_ROUTE, watchSnapshotRoute } from '../../src/host/snapshotRoute'
import { HEADS_ROUTE, watchHeadsChannel } from '../../src/host/headsRoute'
import { buildRows, type ScanEntry, type WorkspaceState } from '../../src/host/overviewCorpus'
import { FACTS_ROUTE, watchFactsChannel } from '../../src/host/facts'
import { resolveBounds } from '../../src/host/config'
import { connectionOf, fakeCtx, observationOf, postJson } from './helpers/ctx'
import { assistantMessage, header, userMessage } from './helpers/events'

describe('dual-version projection faces (0.2.x and 0.3.0-alpha.1)', () => {
  test('liveSnapshotOf prefers getProjections, falls back to snapshot, else returns undefined', () => {
    const calls: string[] = []
    const modern = liveSnapshotOf({
      getProjections: (session, keys) => {
        calls.push(`getProjections:${String(session)}:${keys === undefined ? '' : [...keys].join(',')}`)
        return { asOfSeq: 5, values: { a: 1 } }
      },
      snapshot: () => {
        calls.push('snapshot')
        return { asOfSeq: 1, values: { a: 0 } }
      },
    })
    assert.deepEqual(modern('s1', ['a']), { asOfSeq: 5, values: { a: 1 } })
    assert.deepEqual(calls, ['getProjections:s1:a'])

    const legacy = liveSnapshotOf({
      snapshot: (session) => {
        calls.push(`legacy:${String(session)}`)
        return { asOfSeq: 2, values: { b: 2 } }
      },
    })
    assert.deepEqual(legacy('s2'), { asOfSeq: 2, values: { b: 2 } })
    assert.deepEqual(calls, ['getProjections:s1:a', 'legacy:s2'])

    assert.equal(liveSnapshotOf(undefined)('s3'), undefined)
    assert.equal(liveSnapshotOf({})('s3'), undefined)
  })

  test('cachedSnapshotOf prefers getProjectionsFromCache, falls back to cachedSnapshot, else returns undefined', () => {
    const calls: string[] = []
    const modern = cachedSnapshotOf(
      {
        getProjectionsFromCache: (hdr, keys) => {
          calls.push(`getProjectionsFromCache:${String(hdr)}:${keys === undefined ? '' : [...keys].join(',')}`)
          return { asOfSeq: 9, values: { contextTimeline: { ok: true } } }
        },
      },
      {
        cachedSnapshot: () => {
          calls.push('cachedSnapshot')
          return { asOfSeq: 1, values: {} }
        },
      },
    )
    assert.deepEqual(modern('h1', ['contextTimeline']), { asOfSeq: 9, values: { contextTimeline: { ok: true } } })
    assert.deepEqual(calls, ['getProjectionsFromCache:h1:contextTimeline'])

    const legacy = cachedSnapshotOf(
      {},
      {
        cachedSnapshot: (hdr) => {
          calls.push(`legacy:${String(hdr)}`)
          return { asOfSeq: 4, values: { ok: true } }
        },
      },
    )
    assert.deepEqual(legacy('h2'), { asOfSeq: 4, values: { ok: true } })
    assert.deepEqual(calls, ['getProjectionsFromCache:h1:contextTimeline', 'legacy:h2'])

    assert.equal(cachedSnapshotReaderOf(undefined, undefined), undefined)
    assert.equal(cachedSnapshotReaderOf({}, {}), undefined)
    assert.equal(cachedSnapshotOf(undefined, undefined)('h3'), undefined)
  })

  test('snapshot, heads, overviewCorpus, and facts routes work on 0.3.0-alpha.1 without cache.cachedSnapshot', async () => {
    const ctx = new Context()
    const routes = new Map<string, (request: Request) => Promise<Response>>()
    ctx.provide('connection', {
      fetch: {
        register: (route: { path: string; fetch: (request: Request) => Promise<Response> }) => {
          routes.set(route.path, route.fetch)
          return () => { routes.delete(route.path) }
        },
      },
    })
    ctx.provide('sessionQuery', {
      listSessions: async () => [{ header: { id: 'cold-1', version: 4, createdAt: 1, cwd: '/tmp', isSeeded: false } }],
    })
    ctx.provide('sessions', { get: (id: string) => (id === 'live-1' ? { id: 'live-1' } : undefined) })
    const timeline = {
      ok: true,
      current: { system: 1, tools: 0, user: 2, inject: 0, skill: 0, assistant: 3, tool: 0, total: 6 },
      counts: { turns: 1, steps: 1, injects: 0, compactions: 0, prunes: 0 },
    }
    const activity = { days: { '2026-12-01': { tokens: 6, requests: 1 } } }
    const projections = {
      getProjections: () => ({ asOfSeq: 5, values: { contextTimeline: timeline, contextActivity: activity } }),
      getProjectionsFromCache: () => ({ asOfSeq: 4, values: { contextTimeline: timeline, contextActivity: activity } }),
    }
    ctx.provide('sessionProjections', projections)
    // 0.3.0-alpha.1 SessionProjectionCache has no cachedSnapshot or coldSnapshot.
    ctx.provide('sessionProjectionCache', { checkpointRowsForHeader: () => undefined })

    watchSnapshotRoute(ctx)
    watchHeadsChannel(ctx)
    for (let i = 0; i < 200 && (!routes.has(SNAPSHOT_ROUTE) || !routes.has(HEADS_ROUTE)); i++) {
      await new Promise(resolve => setTimeout(resolve, 1))
    }

    const snapRes = await routes.get(SNAPSHOT_ROUTE)!(new Request(`http://dsh.test${SNAPSHOT_ROUTE}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ ids: ['cold-1'] }),
    }))
    const snapBody = await snapRes.json() as { ok: boolean; value: Record<string, Record<string, unknown>> }
    assert.equal(snapBody.ok, true)
    assert.ok(snapBody.value['cold-1']?.contextTimeline !== undefined)

    const headsRes = await routes.get(HEADS_ROUTE)!(new Request(`http://dsh.test${HEADS_ROUTE}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ ids: ['live-1', 'cold-1'] }),
    }))
    const headsBody = await headsRes.json() as { ok: boolean; value: Record<string, { asOfSeq?: number }> }
    assert.equal(headsBody.ok, true)
    assert.equal(headsBody.value['live-1']?.asOfSeq, 5)
    assert.equal(headsBody.value['cold-1']?.asOfSeq, 4)

    const entries: ScanEntry[] = [{
      id: 'cold-1',
      header: { id: 'cold-1', createdAt: 1, cwd: '/tmp' },
      facts: { id: 'cold-1', createdAt: 1, cwd: '/tmp' },
      live: false,
      session: undefined,
      signature: 'sig-1',
    }]
    const workspace: WorkspaceState = { archived: new Set(), groups: new Map(), titles: [], signature: '' }
    const built = await buildRows(new Map(), { entries }, workspace, {}, projections, ctx)
    assert.equal(built.rows.length, 1)
    assert.equal(built.rows[0].session.timeline?.total, 6)

    const coldObs = observationOf([
      header(1, { model: 'deepseek-v4-flash', provider: 'deepseek' }),
      userMessage(2, [{ type: 'text', text: 'hi' }], { kind: 'user' }),
      assistantMessage(3, { turn: 1, step: 0, usage: { inputTokens: 10, outputTokens: 5 } }),
    ] as never[], { header: { id: 'cold-1', createdAt: 1, cwd: '/tmp' } })
    const factsFake = fakeCtx({
      connection: connectionOf(),
      sessionQuery: { observeSession: async () => coldObs },
      sessionPersistence: { id: 'p' },
      sessionProjectionCache: {},
      sessionProjections: {
        getProjectionsFromCache: () => ({ asOfSeq: 3, values: { sessionStats: { turns: 1, steps: 1 } } }),
      },
    })
    watchFactsChannel(factsFake.ctx, resolveBounds({}))
    const factsBody = await postJson(factsFake.captured, FACTS_ROUTE, { sessionId: 'cold-1', parts: ['stats'] })
    const value = factsBody.value as { asOfSeq?: number; parts: { stats?: { sessionStats?: unknown } } }
    assert.equal(value.asOfSeq, 3)
    assert.deepEqual(value.parts.stats?.sessionStats, { turns: 1, steps: 1 })
  })
})
