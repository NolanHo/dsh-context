import assert from 'node:assert/strict'
import { describe, test } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { watchActivityBackfill } from '../../src/host/backfill'
import { arm, FAST_PACING, fakeState, trigger, until } from './helpers/backfill'

function fakeStatPersistence(stat: (id: string) => Promise<unknown>) {
  return {
    open: async (id: string) => ({
      header: { id, version: 1, createdAt: 1, cwd: `/repo/${id}`, isSeeded: false },
      inheritedEventCount: 0,
      read: async () => ({ events: [] }),
      close: async () => {},
    }),
    stat,
  }
}

describe('watchActivityBackfill — 0.3.0-alpha.1 sessionData + getProjectionsFromCache path', () => {
  test('probes via getProjectionsFromCache and folds cold sessions via sessionData.open + getProjections', async () => {
    const ctx = new Context()
    const state = fakeState([
      { header: { id: 'warm', cwd: '/repo/warm' } },
      { header: { id: 'cold', cwd: '/repo/cold' } },
    ])
    const opened: { id: string; mode: string }[] = []
    const projected: { id: string; keys: readonly string[] | undefined }[] = []
    ctx.provide('sessionProjections', {
      getProjectionsFromCache: (header: { id: string }) => {
        if (header.id === 'warm') {
          return { asOfSeq: 0, values: { contextActivity: { days: {} }, contextTimeline: { ok: true } } }
        }
      },
      getProjections: (subject: { header: { id: string } }, keys?: readonly string[]) => {
        projected.push({ id: subject.header.id, keys })
        return {
          asOfSeq: 2,
          values: {
            contextTimeline: {
              ok: true,
              current: { system: 1, tools: 0, user: 0, inject: 0, skill: 0, assistant: 0, tool: 0, total: 1 },
              counts: { turns: 1, steps: 1, injects: 0, compactions: 0, prunes: 0 },
            },
            contextActivity: { days: {} },
          },
        }
      },
    })
    ctx.provide('sessionData', {
      open: async (id: string, opts: { mode: string }) => {
        opened.push({ id, mode: opts.mode })
        return {
          header: { id, version: 4, createdAt: 1, cwd: `/repo/${id}`, isSeeded: false },
          seq: 3,
          readEvents: async () => [],
        }
      },
    })
    const route = arm(ctx, state, {
      sessionProjectionCache: { checkpointRowsForHeader: () => {} },
    })
    const handle = watchActivityBackfill(ctx, undefined, FAST_PACING)
    await trigger(route)
    await until(() => (handle.coverage().complete ? true : undefined), '0.3.0-alpha.1 backfill pass completed')
    assert.deepEqual(opened, [{ id: 'cold', mode: 'read' }])
    assert.deepEqual(projected, [{ id: 'cold', keys: ['contextTimeline', 'contextActivity', 'title', 'sessionListMetadata'] }])
    assert.equal(handle.coverage().covered, 2)
    handle()
  })

  test('0.3.0-alpha.1 large sessions above the worker threshold fold off-thread via data.readEvents()', async () => {
    const ctx = new Context()
    const state = fakeState([{ header: { id: 'big', cwd: '/repo/big' } }])
    let readEventsCalls = 0
    let getProjectionsCalls = 0
    ctx.provide('sessionProjections', {
      getProjectionsFromCache: () => {},
      getProjections: () => {
        getProjectionsCalls++
        return { asOfSeq: 0, values: {} }
      },
    })
    ctx.provide('sessionData', {
      open: async (id: string) => ({
        header: { id, version: 4, createdAt: 1, cwd: `/repo/${id}`, isSeeded: false },
        seq: 30_005,
        readEvents: async () => {
          readEventsCalls++
          return [{ seq: 30_004, time: 10, type: 'session/created', data: {} }]
        },
      }),
    })
    const saved: string[] = []
    const ownCache = {
      load: async () => ({ sessions: new Map(), identities: new Map(), rebuild: new Set<string>() }),
      probe: async () => ({ warm: new Set<string>(), rebuild: new Set<string>(), identities: new Map() }),
      refresh: async () => ({ identities: new Map(), changed: new Set<string>() }),
      capture: async (ids: readonly string[]) => new Map(ids.map(id => [id, { path: `/repo/${id}`, sizeBytes: 10, mtimeMs: 1 }])),
      save: async (records: readonly { session: { id: string } }[]) => {
        for (const r of records) saved.push(r.session.id)
        return true
      },
      flush: async () => {},
      dispose: async () => {},
    }
    const pool = {
      fold: async () => ({
        timeline: {
          ok: true,
          current: { system: 1, tools: 0, user: 0, inject: 0, skill: 0, assistant: 0, tool: 0, total: 1 },
          counts: { turns: 1, steps: 1, injects: 0, compactions: 0, prunes: 0 },
        },
        activity: { days: {} },
        blank: false,
        lastPromptAt: 10,
      }),
      dispose: () => {},
    }
    const route = arm(ctx, state, {
      sessionProjectionCache: {},
      sessionPersistence: fakeStatPersistence(async (id: string) => ({ path: `/repo/${id}`, sizeBytes: 10, mtimeMs: 1 })),
    })
    const handle = watchActivityBackfill(ctx, undefined, FAST_PACING, { ownCache, config: {}, pool })
    await trigger(route)
    await until(() => (handle.coverage().complete ? true : undefined), '0.3.0-alpha.1 worker fold completed')
    assert.equal(readEventsCalls, 1)
    assert.equal(getProjectionsCalls, 0)
    assert.deepEqual(saved, ['big'])
    handle()
  })
})
