import type { Context } from '@deepseek-ai/cordis'
import type { SessionEvent } from '@deepseek-ai/dsh-session'
import type { HeaderRecord } from '../shared/types'
import type { FoldBounds } from './config'
import { type ColdReadGate, makeColdReadGate } from './coldRead'
import { foldLog } from './detailShadow'
import { stateBytesOf, type TimelineState } from './foldState'
import { makeFoldCache } from './foldCache'
import { createContextHeadersDefinition, headerRecordsOf } from './headers'
import { asRecord } from './record'
import { leaseOf, observeOf, revisionOf } from './postRoute'
import { serviceIdentityOf } from './serviceIdentity'

export interface ColdTimelineStateEntry {
  state: TimelineState
  headers: HeaderRecord[]
  header: Record<string, unknown> | undefined
}

export interface ColdTimelineStatesOptions {
  coldReads?: ColdReadGate
  idleSweepMs?: number
  resolve?: (name: string) => string | undefined
}

export interface ColdTimelineStateOptions {
  trustedOnly?: boolean
  signal?: AbortSignal
}

export interface ColdTimelineStates {
  touch(): void
  stateOf(sessionId: string, options?: ColdTimelineStateOptions): Promise<ColdTimelineStateEntry | null>
}

interface CachedEntry {
  persistence: unknown
  revision: string
  trusted: boolean
  state: TimelineState
  headers: HeaderRecord[]
  header: Record<string, unknown> | undefined
}

interface PersistenceStatFace {
  stat?(id: string, options?: { signal?: AbortSignal }): Promise<unknown>
}

interface InflightRead {
  readonly promise: Promise<ColdTimelineStateEntry | null>
  readonly controller: AbortController
  readonly onLastAbort: () => void
  waiters: number
}

const STATE_CACHE_MAX = 4

const STATE_CACHE_BYTES = 64 * 1024 * 1024

function isAborted(signal?: AbortSignal): boolean {
  return signal?.aborted === true
}

async function statRevisionOf(
  rawPersistence: unknown,
  sessionId: string,
  signal?: AbortSignal,
): Promise<{ revision: string; header: Record<string, unknown> | undefined } | undefined> {
  const persistence = rawPersistence as PersistenceStatFace | undefined
  if (typeof persistence?.stat !== 'function') return undefined
  try {
    const snapshot = await persistence.stat(sessionId, signal === undefined ? undefined : { signal })
    const revision = revisionOf(snapshot)
    if (revision === undefined) return undefined
    return { revision, header: asRecord(asRecord(snapshot)?.header) ?? undefined }
  } catch {
    return undefined
  }
}

async function joinInflight(job: InflightRead, signal?: AbortSignal): Promise<ColdTimelineStateEntry | null> {
  job.waiters += 1
  if (signal === undefined) {
    try {
      return await job.promise
    } finally {
      job.waiters -= 1
    }
  }
  let onAbort!: () => void
  let released = false
  const release = (): void => {
    if (released) return
    released = true
    signal.removeEventListener('abort', onAbort)
    job.waiters -= 1
    if (job.waiters === 0 && isAborted(signal)) {
      job.onLastAbort()
      job.controller.abort()
    }
  }
  const aborted = new Promise<null>((resolve) => {
    onAbort = (): void => {
      release()
      resolve(null)
    }
    signal.addEventListener('abort', onAbort, { once: true })
  })
  try {
    return await Promise.race([job.promise, aborted])
  } finally {
    release()
  }
}

function coldCursorOf(events: readonly unknown[]): string {
  for (let index = events.length - 1; index >= 0; index--) {
    const seq = asRecord(events[index])?.seq
    if (typeof seq === 'number' && Number.isFinite(seq)) return `cold-seq:${String(seq)}`
  }
  return 'cold-seq:-1'
}

function headersOfEvents(events: readonly unknown[], resolve?: (name: string) => string | undefined): HeaderRecord[] {
  const definition = createContextHeadersDefinition(resolve)
  let state = definition.init()
  for (const event of events) {
    if (event !== null && typeof event === 'object' && typeof (event as { type?: unknown }).type === 'string') {
      state = definition.apply(state, event as never)
    }
  }
  return headerRecordsOf(state, resolve)
}

export function createColdTimelineStates(ctx: Context, bounds: FoldBounds, options: ColdTimelineStatesOptions = {}): ColdTimelineStates {
  const coldReads = options.coldReads ?? makeColdReadGate()
  const cache = makeFoldCache<CachedEntry>(ctx, {
    maxEntries: STATE_CACHE_MAX,
    maxBytes: STATE_CACHE_BYTES,
    bytesOf: entry => stateBytesOf(entry.state),
    idleMs: options.idleSweepMs,
  })
  const inflight = new Map<string, InflightRead>()
  ctx.effect(() => () => {
    for (const job of inflight.values()) job.controller.abort()
    inflight.clear()
  }, 'dsh-context: cold timeline inflight')
  return {
    touch(): void {
      cache.touch()
    },
    async stateOf(sessionId, { trustedOnly = false, signal } = {}): Promise<ColdTimelineStateEntry | null> {
      cache.touch()
      if (isAborted(signal)) return null
      const observe = observeOf(ctx)
      if (observe === undefined) return null

      const rawPersistence: unknown = ctx.get('sessionPersistence')
      const persistence = serviceIdentityOf(rawPersistence)
      const maybeCached = cache.get(sessionId, entry => entry.persistence === persistence && entry.trusted)
      if (maybeCached !== undefined) {
        const statted = await statRevisionOf(rawPersistence, sessionId, signal)
        if (isAborted(signal)) return null
        if (statted !== undefined && statted.revision === maybeCached.revision) {
          return { state: maybeCached.state, headers: maybeCached.headers, header: statted.header ?? maybeCached.header }
        }
      }

      const inflightKey = `${trustedOnly ? '1' : '0'}\0${sessionId}`
      let job = inflight.get(inflightKey)
      if (job === undefined) {
        const controller = new AbortController()
        const read = async (): Promise<ColdTimelineStateEntry | null> => {
          let observation: unknown
          try {
            observation = await observe(sessionId, { projectionMode: 'none', signal: controller.signal })
          } catch (error) {
            if (isAborted(controller.signal)) return null
            throw error
          }
          const release = leaseOf(observation)
          try {
            if (isAborted(controller.signal)) return null
            const currentPersistence = serviceIdentityOf(ctx.get('sessionPersistence'))
            const events = asRecord(observation)?.events
            if (!Array.isArray(events)) return null
            const observedRevision = revisionOf(observation)
            const revision = observedRevision ?? coldCursorOf(events)
            const header = asRecord(asRecord(observation)?.header) ?? undefined
            const cached = cache.get(sessionId, entry => entry.revision === revision
              && entry.persistence === currentPersistence
              && (!trustedOnly || entry.trusted))
            if (cached !== undefined) return { state: cached.state, headers: cached.headers, header }
            const state = (await foldLog(events as SessionEvent[], bounds, () => isAborted(controller.signal))).state
            if (isAborted(controller.signal)) return null
            const headers = headersOfEvents(events, options.resolve)
            cache.set(sessionId, {
              persistence: currentPersistence,
              revision,
              trusted: observedRevision !== undefined,
              state,
              headers,
              header,
            })
            return { state, headers, header }
          } finally {
            release()
          }
        }
        const removeInflight = (): void => {
          if (inflight.get(inflightKey)?.controller === controller) inflight.delete(inflightKey)
        }
        const promise = coldReads.admit(read, { signal: controller.signal })
          .then(entry => entry ?? null)
          .finally(removeInflight)
        void promise.catch(() => {})
        job = { promise, controller, onLastAbort: removeInflight, waiters: 0 }
        inflight.set(inflightKey, job)
      }
      return await joinInflight(job, signal)
    },
  }
}
