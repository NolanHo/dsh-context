export interface ListRecordLike {
  header?: unknown
}

export interface SessionQueryFace {
  listSessions(signal?: AbortSignal): Promise<unknown>
}

export interface ProjectedBlock {
  values?: unknown
  asOfSeq?: unknown
}

export interface SnapshotProjectionsFace {
  snapshot?(session: unknown, keys?: ReadonlySet<string> | readonly string[]): ProjectedBlock | undefined
  getProjections?(subject: unknown, keys?: ReadonlySet<string> | readonly string[]): ProjectedBlock | undefined
  getProjectionsFromCache?(
    header: unknown,
    keys?: ReadonlySet<string> | readonly string[],
    options?: { readonly acceptLowerFormatVersion?: boolean },
  ): ProjectedBlock | undefined
}

export interface StateProjectionsFace {
  stateOf?(session: unknown, key: string): unknown
  snapshot?(session: unknown, keys?: ReadonlySet<string> | readonly string[]): unknown
  getProjections?(subject: unknown, keys?: ReadonlySet<string> | readonly string[]): unknown
  getProjectionsFromCache?(
    header: unknown,
    keys?: ReadonlySet<string> | readonly string[],
    options?: { readonly acceptLowerFormatVersion?: boolean },
  ): unknown
}

export interface CachedSnapshotFace {
  cachedSnapshot?(header: unknown, keys?: ReadonlySet<string> | readonly string[]): ProjectedBlock | undefined
}

export type LiveSnapshotReader = (
  session: unknown,
  keys?: ReadonlySet<string> | readonly string[],
) => ProjectedBlock | undefined

export type CachedSnapshotReader = (
  header: unknown,
  keys?: ReadonlySet<string> | readonly string[],
) => ProjectedBlock | undefined

export function liveSnapshotOf(
  projections: SnapshotProjectionsFace | StateProjectionsFace | undefined,
): LiveSnapshotReader {
  if (typeof projections?.getProjections === 'function') {
    const read = projections.getProjections.bind(projections)
    return (session, keys) => read(session, keys) as ProjectedBlock | undefined
  }
  if (typeof projections?.snapshot === 'function') {
    const read = projections.snapshot.bind(projections)
    return (session, keys) => read(session, keys) as ProjectedBlock | undefined
  }
  return () => undefined
}

export function cachedSnapshotReaderOf(
  projections: SnapshotProjectionsFace | StateProjectionsFace | undefined,
  cache: CachedSnapshotFace | undefined,
): CachedSnapshotReader | undefined {
  if (typeof projections?.getProjectionsFromCache === 'function') {
    const read = projections.getProjectionsFromCache.bind(projections)
    return (header, keys) => read(header, keys) as ProjectedBlock | undefined
  }
  if (typeof cache?.cachedSnapshot === 'function') {
    const read = cache.cachedSnapshot.bind(cache)
    return (header, keys) => read(header, keys)
  }
  return undefined
}

export function cachedSnapshotOf(
  projections: SnapshotProjectionsFace | StateProjectionsFace | undefined,
  cache: CachedSnapshotFace | undefined,
): CachedSnapshotReader {
  return cachedSnapshotReaderOf(projections, cache) ?? (() => undefined)
}

export interface SessionsFace {
  get?(id: string): unknown
}
