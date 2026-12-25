/**
 * SHA-256 content-addressed disk LRU audio cache for `@elysia-ai/plugin-tts`.
 *
 * Persists synthesized audio buffers under `data/cache/tts/` using atomic
 * temp-file + fsync + rename writes (with Windows transient lock retries),
 * strict path-injection containment checks, and dual capacity + entry-count
 * least-recently-used eviction.
 */

import { createHash, randomBytes } from 'node:crypto'
import { realpathSync } from 'node:fs'
import { mkdir, open, readdir, rename, stat, unlink, utimes } from 'node:fs/promises'
import path from 'node:path'
import { AsyncSerialMutex, isPathInsideRoot, readErrnoCode } from '@elysia-ai/kernel'
import {
  createTtsError,
  DEFAULT_MAX_CACHE_ENTRIES,
  DEFAULT_MAX_CACHE_MB,
  formatTtsErrorMessage,
  TtsAudioFormat,
  type TtsChannelRecord,
  TtsErrorCode,
} from './config.ts'

/** Number of bytes per MiB (`1,048,576`). */
export const BYTES_PER_MIB = 1_024 * 1_024

const CACHE_KEY_SCHEMA_VERSION = 1
const SHA256_ALGORITHM = 'sha256'
const SHA256_HEX_DIGEST = 'hex'
const UTF8_ENCODING = 'utf8'
const FILE_OPEN_WRITE_FLAG = 'w'
const MIN_CACHE_LIMIT = 1
const SHA256_HEX_PATTERN = /^[0-9a-f]{64}$/
const CACHE_FILENAME_PATTERN = /^([0-9a-f]{64})\.(mp3|wav|ogg)$/
const VALID_AUDIO_FORMATS: ReadonlySet<string> = new Set([
  TtsAudioFormat.MP3,
  TtsAudioFormat.WAV,
  TtsAudioFormat.OGG,
])
const TEMP_FILE_PREFIX = '.'
const TEMP_FILE_SUFFIX = '.tmp'
const TEMP_NONCE_BYTES = 6
const RENAME_MAX_ATTEMPTS = 8
const RENAME_BACKOFF_STEP_MS = 20
const ENOENT_ERRNO = 'ENOENT'
const RETRYABLE_RENAME_ERRNOS: ReadonlySet<string> = new Set(['EACCES', 'EBUSY', 'EPERM'])

/**
 * Input dimensions deterministically hashed into a SHA-256 TTS cache key.
 */
export interface TtsCacheKeyParams {
  readonly channelId: string
  readonly revision: number
  readonly voice: string
  readonly format: TtsAudioFormat
  readonly speed: number
  readonly emotion?: string
  readonly text: string
  /** Optional SHA-256 fingerprint of channel config and creation instance (see {@link computeChannelCacheFingerprint}). */
  readonly channelFingerprint?: string
}

/**
 * Configuration options for {@link TtsDiskCache}.
 */
export interface TtsDiskCacheOptions {
  /** Absolute or relative directory where cached audio files are stored. */
  readonly cacheDir: string
  /** Optional explicit byte ceiling overriding `maxCacheMb` (useful for fine-grained limits/tests). */
  readonly maxCacheBytes?: number
  /** Maximum cache capacity in MiB when `maxCacheBytes` is omitted (defaults to `512 MiB`). */
  readonly maxCacheMb?: number
  /** Maximum number of cached audio files retained before LRU eviction (defaults to `2000`). */
  readonly maxCacheEntries?: number
  /** Optional injectable wall clock returning UTC epoch milliseconds. */
  readonly now?: () => number
}

/**
 * Snapshot statistics returned by {@link TtsDiskCache.getStats}.
 */
export interface TtsDiskCacheStats {
  readonly cacheDir: string
  readonly entryCount: number
  readonly totalBytes: number
  readonly maxBytes: number
  readonly maxEntries: number
}

interface CacheIndexEntry {
  readonly indexKey: string
  readonly filePath: string
  readonly sizeBytes: number
  lastAccessMs: number
}

function computeSha256Hex(payload: string): string {
  return createHash(SHA256_ALGORITHM).update(payload, UTF8_ENCODING).digest(SHA256_HEX_DIGEST)
}

function buildIndexKey(cacheKey: string, format: TtsAudioFormat): string {
  return `${cacheKey}.${format}`
}

function sleepMs(durationMs: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, durationMs)
  })
}

async function unlinkIfExists(filePath: string): Promise<void> {
  try {
    await unlink(filePath)
  } catch (error: unknown) {
    if (readErrnoCode(error) !== ENOENT_ERRNO) {
      throw error
    }
  }
}

async function renameWithRetry(sourcePath: string, targetPath: string): Promise<void> {
  for (let attempt = 1; attempt <= RENAME_MAX_ATTEMPTS; attempt += 1) {
    try {
      await rename(sourcePath, targetPath)
      return
    } catch (error: unknown) {
      const errnoCode = readErrnoCode(error)
      if (
        !errnoCode ||
        !RETRYABLE_RENAME_ERRNOS.has(errnoCode) ||
        attempt === RENAME_MAX_ATTEMPTS
      ) {
        throw error
      }
      await sleepMs(RENAME_BACKOFF_STEP_MS * attempt)
    }
  }
}

async function writeBinaryAtomically(targetPath: string, payloadBytes: Uint8Array): Promise<void> {
  const dirPath = path.dirname(targetPath)
  const nonce = randomBytes(TEMP_NONCE_BYTES).toString(SHA256_HEX_DIGEST)
  const tempPath = path.join(
    dirPath,
    `${TEMP_FILE_PREFIX}${path.basename(targetPath)}.${String(process.pid)}.${nonce}${TEMP_FILE_SUFFIX}`,
  )

  const fileHandle = await open(tempPath, FILE_OPEN_WRITE_FLAG)
  try {
    await fileHandle.writeFile(payloadBytes)
    await fileHandle.sync()
  } catch (error: unknown) {
    await fileHandle.close().catch(() => {})
    await unlinkIfExists(tempPath).catch(() => {})
    throw error
  }
  await fileHandle.close()

  try {
    await renameWithRetry(tempPath, targetPath)
  } catch (error: unknown) {
    await unlinkIfExists(tempPath).catch(() => {})
    throw error
  }
}

function sortJsonKeysRecursively(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(sortJsonKeysRecursively)
  }
  if (value !== null && typeof value === 'object') {
    const record = value as Readonly<Record<string, unknown>>
    const sortedRecord: Record<string, unknown> = {}
    for (const key of Object.keys(record).sort()) {
      sortedRecord[key] = sortJsonKeysRecursively(record[key])
    }
    return sortedRecord
  }
  return value
}

function normalizeConfigJsonForFingerprint(configJson: string): unknown {
  try {
    return sortJsonKeysRecursively(JSON.parse(configJson))
  } catch {
    return configJson
  }
}

/**
 * Compute a deterministic SHA-256 fingerprint capturing a channel's effective synthesis
 * configuration and creation instance so deleted-and-recreated channels (which reset to
 * `revision = 1`) or changed driver configs cannot hit stale disk cache entries.
 *
 * @param channel - Persisted TTS channel record.
 * @returns 64-character lowercase hexadecimal SHA-256 digest.
 */
export function computeChannelCacheFingerprint(channel: TtsChannelRecord): string {
  const payload = JSON.stringify([
    CACHE_KEY_SCHEMA_VERSION,
    channel.kind,
    channel.endpoint,
    channel.createdAt,
    normalizeConfigJsonForFingerprint(channel.configJson),
  ])
  return computeSha256Hex(payload)
}

/**
 * Compute a deterministic 64-character lowercase SHA-256 cache key for a TTS sentence request.
 *
 * @param params - Channel identity, revision, voice, format, speed, emotion, text, and optional channel fingerprint.
 * @returns 64-character lowercase hexadecimal SHA-256 digest.
 */
export function computeTtsCacheKey(params: TtsCacheKeyParams): string {
  const canonicalPayload = JSON.stringify([
    CACHE_KEY_SCHEMA_VERSION,
    params.channelId,
    params.revision,
    params.voice,
    params.format,
    params.speed,
    params.emotion ?? '',
    params.text,
    params.channelFingerprint ?? '',
  ])
  return computeSha256Hex(canonicalPayload)
}

function resolveCanonicalDirPath(targetPath: string): string {
  const normalizedTarget = path.resolve(targetPath)
  const trailingSegments: string[] = []
  let currentPath = normalizedTarget

  while (true) {
    try {
      const canonicalAnchor = realpathSync(currentPath)
      return trailingSegments.length === 0
        ? canonicalAnchor
        : path.join(canonicalAnchor, ...trailingSegments.reverse())
    } catch {
      const parentPath = path.dirname(currentPath)
      if (parentPath === currentPath) {
        return normalizedTarget
      }
      trailingSegments.push(path.basename(currentPath))
      currentPath = parentPath
    }
  }
}

function assertValidCacheKeyAndFormat(cacheKey: string, format: TtsAudioFormat): void {
  if (!SHA256_HEX_PATTERN.test(cacheKey) || !VALID_AUDIO_FORMATS.has(format)) {
    throw createTtsError({
      code: TtsErrorCode.CACHE_PATH_FORBIDDEN,
      message: 'Invalid TTS cache key or audio format',
      details: { format },
    })
  }
}

function buildContainedCacheFilePath(
  normalizedRoot: string,
  cacheKey: string,
  format: TtsAudioFormat,
): string {
  const candidatePath = path.resolve(normalizedRoot, `${cacheKey}.${format}`)
  if (
    !isPathInsideRoot(candidatePath, normalizedRoot) ||
    path.dirname(candidatePath) !== normalizedRoot
  ) {
    throw createTtsError({
      code: TtsErrorCode.CACHE_PATH_FORBIDDEN,
      message: 'Resolved TTS cache file path escapes configured cache directory',
    })
  }
  return candidatePath
}

/**
 * Validate a SHA-256 cache key and audio format, returning a strictly contained canonical path under `cacheDir`.
 *
 * Blocks path traversal (`..`), path separators, null bytes, non-hex keys, and unsupported extensions,
 * and resolves symlinks / Windows `subst` drives via `realpathSync` so generated `file://` URLs match
 * `plugin-audio`'s canonicalized path checks.
 *
 * @param cacheDir - Root directory dedicated to TTS cache files.
 * @param cacheKey - 64-character lowercase hex SHA-256 digest.
 * @param format - Validated {@link TtsAudioFormat} (`mp3`, `wav`, or `ogg`).
 * @returns Canonical absolute path guaranteed to stay strictly inside `cacheDir`.
 * @throws {ElysiaError} With `TTS_CACHE_PATH_FORBIDDEN` (403) on any invalid or escaping path.
 */
export function resolveSafeCacheFilePath(
  cacheDir: string,
  cacheKey: string,
  format: TtsAudioFormat,
): string {
  assertValidCacheKeyAndFormat(cacheKey, format)
  const normalizedRoot = resolveCanonicalDirPath(cacheDir)
  return buildContainedCacheFilePath(normalizedRoot, cacheKey, format)
}

/**
 * Content-addressed SHA-256 disk LRU cache with atomic writes and dual byte/count eviction.
 */
export class TtsDiskCache {
  private cacheDir: string
  private readonly maxBytes: number
  private readonly maxEntries: number
  private readonly now: () => number
  private readonly writeMutex = new AsyncSerialMutex()
  private readonly entries = new Map<string, CacheIndexEntry>()
  private readonly pinnedFilePaths = new Map<string, number>()
  private totalBytes = 0
  private isInitialized = false

  /**
   * Create a new {@link TtsDiskCache} bound to `options.cacheDir`.
   *
   * @param options - Cache directory, byte/entry budgets, and optional clock hook.
   */
  constructor(options: TtsDiskCacheOptions) {
    this.cacheDir = resolveCanonicalDirPath(options.cacheDir)
    this.maxBytes = Math.max(
      MIN_CACHE_LIMIT,
      Math.floor(
        options.maxCacheBytes ?? (options.maxCacheMb ?? DEFAULT_MAX_CACHE_MB) * BYTES_PER_MIB,
      ),
    )
    this.maxEntries = Math.max(
      MIN_CACHE_LIMIT,
      Math.floor(options.maxCacheEntries ?? DEFAULT_MAX_CACHE_ENTRIES),
    )
    this.now = options.now ?? (() => Date.now())
  }

  /** Resolved canonical absolute cache directory path. */
  get directory(): string {
    return this.cacheDir
  }

  /**
   * Ensure the cache directory exists, canonicalize its real path via `realpathSync`, purge stale `.tmp`
   * artifacts, index existing `<sha256>.<format>` files in LRU order, and enforce configured capacity bounds.
   */
  async init(): Promise<void> {
    await this.writeMutex.runExclusive(async () => {
      await mkdir(this.cacheDir, { recursive: true })
      this.cacheDir = resolveCanonicalDirPath(this.cacheDir)
      const scannedEntries = await this.scanExistingFiles()
      scannedEntries.sort((left, right) => left.lastAccessMs - right.lastAccessMs)

      this.entries.clear()
      this.totalBytes = 0
      for (const entry of scannedEntries) {
        this.entries.set(entry.indexKey, entry)
        this.totalBytes += entry.sizeBytes
      }

      this.isInitialized = true
      await this.pruneLocked()
    })
  }

  /**
   * Look up a cached audio file by SHA-256 key and format, refreshing its LRU recency on hit.
   *
   * @param cacheKey - 64-character lowercase hex SHA-256 digest.
   * @param format - Expected audio format extension.
   * @returns Canonical absolute path to the cached audio file, or `null` on cache miss.
   */
  async get(cacheKey: string, format: TtsAudioFormat): Promise<string | null> {
    assertValidCacheKeyAndFormat(cacheKey, format)
    if (!this.isInitialized) await this.init()
    buildContainedCacheFilePath(this.cacheDir, cacheKey, format)

    const indexKey = buildIndexKey(cacheKey, format)
    return this.writeMutex.runExclusive(async () => {
      const cachedEntry = this.entries.get(indexKey)
      if (cachedEntry === undefined) return null

      try {
        const fileStat = await stat(cachedEntry.filePath)
        if (!fileStat.isFile()) {
          this.removeEntryFromIndex(cachedEntry)
          return null
        }
      } catch (error: unknown) {
        if (readErrnoCode(error) === ENOENT_ERRNO) {
          this.removeEntryFromIndex(cachedEntry)
          return null
        }
        throw createTtsError({
          code: TtsErrorCode.CACHE_IO_ERROR,
          message: `Failed to stat TTS cache file: ${formatTtsErrorMessage(error)}`,
          cause: error,
        })
      }

      this.touchEntryLocked(cachedEntry)
      const nowDate = new Date(cachedEntry.lastAccessMs)
      await utimes(cachedEntry.filePath, nowDate, nowDate).catch(() => {})
      return cachedEntry.filePath
    })
  }

  /**
   * Atomically persist synthesized audio bytes into the cache and evict LRU items if over budget.
   *
   * @param cacheKey - 64-character lowercase hex SHA-256 digest.
   * @param format - Audio format extension (`mp3`, `wav`, or `ogg`).
   * @param audioBytes - Non-empty synthesized audio payload.
   * @returns Canonical absolute path to the persisted cache file.
   */
  async put(cacheKey: string, format: TtsAudioFormat, audioBytes: Uint8Array): Promise<string> {
    assertValidCacheKeyAndFormat(cacheKey, format)
    if (audioBytes.byteLength === 0) {
      throw createTtsError({
        code: TtsErrorCode.CACHE_IO_ERROR,
        message: 'Cannot cache empty TTS audio payload',
      })
    }
    if (audioBytes.byteLength > this.maxBytes) {
      throw createTtsError({
        code: TtsErrorCode.CACHE_IO_ERROR,
        message: `TTS audio payload (${String(audioBytes.byteLength)} bytes) exceeds max cache budget (${String(this.maxBytes)} bytes)`,
        details: { byteLength: audioBytes.byteLength, maxBytes: this.maxBytes },
      })
    }
    if (!this.isInitialized) await this.init()
    const filePath = buildContainedCacheFilePath(this.cacheDir, cacheKey, format)

    const indexKey = buildIndexKey(cacheKey, format)
    return this.writeMutex.runExclusive(async () => {
      await mkdir(this.cacheDir, { recursive: true })
      try {
        await writeBinaryAtomically(filePath, audioBytes)
      } catch (error: unknown) {
        throw createTtsError({
          code: TtsErrorCode.CACHE_IO_ERROR,
          message: `Failed to write TTS cache file: ${formatTtsErrorMessage(error)}`,
          cause: error,
        })
      }

      const previousEntry = this.entries.get(indexKey)
      if (previousEntry !== undefined) {
        this.removeEntryFromIndex(previousEntry)
      }
      const nextEntry: CacheIndexEntry = {
        indexKey,
        filePath,
        sizeBytes: audioBytes.byteLength,
        lastAccessMs: this.now(),
      }
      this.entries.set(indexKey, nextEntry)
      this.totalBytes += nextEntry.sizeBytes

      await this.pruneLocked(indexKey)
      return filePath
    })
  }

  /**
   * Delete a single cached entry from memory and disk if present.
   *
   * @param cacheKey - 64-character lowercase hex SHA-256 digest.
   * @param format - Audio format extension.
   */
  async delete(cacheKey: string, format: TtsAudioFormat): Promise<void> {
    assertValidCacheKeyAndFormat(cacheKey, format)
    const filePath = buildContainedCacheFilePath(this.cacheDir, cacheKey, format)
    const indexKey = buildIndexKey(cacheKey, format)
    await this.writeMutex.runExclusive(async () => {
      const cachedEntry = this.entries.get(indexKey)
      if (cachedEntry !== undefined) {
        this.removeEntryFromIndex(cachedEntry)
      }
      await unlinkIfExists(filePath)
    })
  }

  /**
   * Remove all cached audio files tracked in the cache directory.
   */
  async clear(): Promise<void> {
    if (!this.isInitialized) await this.init()
    await this.writeMutex.runExclusive(async () => {
      const allEntries = [...this.entries.values()]
      this.entries.clear()
      this.totalBytes = 0
      for (const entry of allEntries) {
        await unlinkIfExists(entry.filePath)
      }
    })
  }

  /**
   * Pin a cached file path in memory while active playback is reading it so concurrent
   * LRU eviction cannot unlink the file before the audio executor finishes decoding it.
   *
   * @param filePath - Absolute path of the cached audio file to protect.
   * @returns Idempotent release callback decrementing the pin count.
   */
  pin(filePath: string): () => void {
    const canonicalPath = path.resolve(filePath)
    this.pinnedFilePaths.set(canonicalPath, (this.pinnedFilePaths.get(canonicalPath) ?? 0) + 1)
    let isReleased = false
    return () => {
      if (isReleased) return
      isReleased = true
      const pinCount = this.pinnedFilePaths.get(canonicalPath) ?? 0
      if (pinCount <= 1) {
        this.pinnedFilePaths.delete(canonicalPath)
      } else {
        this.pinnedFilePaths.set(canonicalPath, pinCount - 1)
      }
    }
  }

  /**
   * Return an immutable snapshot of cache occupancy and configured limits.
   *
   * @returns Frozen {@link TtsDiskCacheStats}.
   */
  getStats(): TtsDiskCacheStats {
    return Object.freeze({
      cacheDir: this.cacheDir,
      entryCount: this.entries.size,
      totalBytes: this.totalBytes,
      maxBytes: this.maxBytes,
      maxEntries: this.maxEntries,
    })
  }

  private async scanExistingFiles(): Promise<CacheIndexEntry[]> {
    const dirEntries = await readdir(this.cacheDir, { withFileTypes: true })
    const collected: CacheIndexEntry[] = []

    for (const dirEntry of dirEntries) {
      if (!dirEntry.isFile()) continue
      const fullPath = path.join(this.cacheDir, dirEntry.name)
      if (dirEntry.name.startsWith(TEMP_FILE_PREFIX) && dirEntry.name.endsWith(TEMP_FILE_SUFFIX)) {
        await unlinkIfExists(fullPath).catch(() => {})
        continue
      }
      if (!CACHE_FILENAME_PATTERN.test(dirEntry.name)) continue

      const fileStat = await stat(fullPath).catch(() => null)
      if (fileStat === null || !fileStat.isFile()) continue
      collected.push({
        indexKey: dirEntry.name,
        filePath: fullPath,
        sizeBytes: fileStat.size,
        lastAccessMs: fileStat.mtimeMs,
      })
    }
    return collected
  }

  private touchEntryLocked(entry: CacheIndexEntry): void {
    entry.lastAccessMs = this.now()
    this.entries.delete(entry.indexKey)
    this.entries.set(entry.indexKey, entry)
  }

  private removeEntryFromIndex(entry: CacheIndexEntry): void {
    this.entries.delete(entry.indexKey)
    this.totalBytes = Math.max(0, this.totalBytes - entry.sizeBytes)
  }

  private async pruneLocked(protectedKey?: string): Promise<void> {
    for (const [indexKey, entry] of this.entries) {
      if (this.totalBytes <= this.maxBytes && this.entries.size <= this.maxEntries) {
        break
      }
      if (indexKey === protectedKey || this.pinnedFilePaths.has(path.resolve(entry.filePath))) {
        continue
      }
      this.removeEntryFromIndex(entry)
      await unlinkIfExists(entry.filePath).catch(() => {})
    }
  }
}
