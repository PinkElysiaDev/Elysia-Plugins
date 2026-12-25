import { realpathSync } from 'node:fs'
import { mkdir, mkdtemp, readdir, readFile, rm, stat, symlink, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { ElysiaError } from '@elysia-ai/kernel'
import { afterEach, describe, expect, it } from 'vitest'
import {
  computeChannelCacheFingerprint,
  computeTtsCacheKey,
  resolveSafeCacheFilePath,
  sanitizeTtsText,
  splitTtsSentences,
  TtsAudioFormat,
  TtsChannelKind,
  TtsDiskCache,
  TtsErrorCode,
} from '../src/index.ts'

const TEMP_DIR_PREFIX = 'elysia-tts-cache-test-'
const MAX_TRUNCATED_LENGTH = 12
const SHORT_SENTENCE_LIMIT = 14
const MIN_LONG_CLAUSE_SEGMENTS = 3
const SHORT_KEY_LENGTH = 63
const NULL_BYTE_KEY_PREFIX_LENGTH = 60
const CACHE_BYTE_BUDGET_TWO_ITEMS = 220
const CACHE_ENTRY_PAYLOAD_BYTES = 100
const OVERSIZED_PAYLOAD_BYTES = 260
const STALE_TEMP_BYTES = 16
const SMALL_ENTRY_BYTES = 32
const MAX_ENTRIES_TWO = 2
const INITIAL_CLOCK_MS = 1_735_000_000_000
const CLOCK_STEP_MS = 1_000
const FILL_BYTE_A = 0x41
const FILL_BYTE_B = 0x42
const FILL_BYTE_C = 0x43
const FILL_BYTE_D = 0x44
const SHA256_HEX_PATTERN = /^[0-9a-f]{64}$/
const SYMLINK_TYPE_WIN32 = 'junction'
const SYMLINK_TYPE_POSIX = 'dir'

const createdTempDirs: string[] = []

async function createTempCacheDir(): Promise<string> {
  const tempDir = await mkdtemp(path.join(os.tmpdir(), TEMP_DIR_PREFIX))
  createdTempDirs.push(tempDir)
  return tempDir
}

function createFilledBytes(length: number, fillByte: number): Uint8Array {
  return new Uint8Array(length).fill(fillByte)
}

function buildTestCacheKey(text: string, format: TtsAudioFormat = TtsAudioFormat.WAV): string {
  return computeTtsCacheKey({
    channelId: 'ch',
    revision: 1,
    voice: 'v',
    format,
    speed: 1,
    text,
  })
}

async function isFilePresent(filePath: string): Promise<boolean> {
  try {
    const fileStat = await stat(filePath)
    return fileStat.isFile()
  } catch {
    return false
  }
}

afterEach(async () => {
  while (createdTempDirs.length > 0) {
    const tempDir = createdTempDirs.pop()
    if (tempDir !== undefined) {
      await rm(tempDir, { recursive: true, force: true })
    }
  }
})

describe('sanitizeTtsText and splitTtsSentences', () => {
  it('strips markdown, code blocks, URLs, emojis, kaomoji, and control characters', () => {
    const rawText = [
      '# **欢迎来到直播间** 🎉✨',
      '查看 [活动页面](https://example.com/event?x=1) 或访问 https://secret.example.org/path',
      '```ts',
      'const secretCode = 42',
      '```',
      '![封面](https://img.example.com/a.png)',
      '今天开心吗 (╯°□°)╯︵ ┻━┻ \u0007\u200B你好！',
    ].join('\n')

    const cleaned = sanitizeTtsText(rawText)
    expect(cleaned).not.toContain('```')
    expect(cleaned).not.toContain('secretCode')
    expect(cleaned).not.toContain('https://')
    expect(cleaned).not.toContain('🎉')
    expect(cleaned).not.toContain('┻━┻')
    expect(cleaned).not.toContain('\u0007')
    expect(cleaned).not.toContain('\u200B')
    expect(cleaned).toContain('欢迎来到直播间')
    expect(cleaned).toContain('活动页面')
    expect(cleaned).toContain('今天开心吗')
    expect(cleaned).toContain('你好！')
  })

  it('truncates long text safely at Unicode code-point boundaries and rejects pure noise', () => {
    const repeated = '这是一段超过最大长度限制的测试文本内容'
    const truncated = sanitizeTtsText(repeated, MAX_TRUNCATED_LENGTH)
    expect(Array.from(truncated).length).toBeLessThanOrEqual(MAX_TRUNCATED_LENGTH)

    expect(sanitizeTtsText('https://example.com 🎉🎉 (≧▽≦) !!!')).toBe('')
    expect(splitTtsSentences('   \u200B https://example.com/only-url   ')).toEqual([])
  })

  it('splits CJK and English sentences while preserving decimals and closing quotes', () => {
    const cjkSentences = splitTtsSentences('第一句。第二句！第三句？“第四句。”')
    expect(cjkSentences).toEqual(['第一句。', '第二句！', '第三句？', '“第四句。”'])

    const englishSentences = splitTtsSentences('Hello world! Price is 3.14 yuan. Ready?')
    expect(englishSentences).toEqual(['Hello world!', 'Price is 3.14 yuan.', 'Ready?'])
  })

  it('breaks overlong sentences on secondary delimiters and hard boundaries', () => {
    const longClause = '今天天气非常不错，适合大家一起听歌聊天，顺便测试一下长句切分效果'
    const segments = splitTtsSentences(longClause, { maxSentenceLength: SHORT_SENTENCE_LIMIT })
    expect(segments.length).toBeGreaterThanOrEqual(MIN_LONG_CLAUSE_SEGMENTS)
    for (const segment of segments) {
      expect(Array.from(segment).length).toBeLessThanOrEqual(SHORT_SENTENCE_LIMIT)
    }
  })
})

describe('TtsDiskCache (SHA-256 atomic writes, path containment, and LRU eviction)', () => {
  it('computes deterministic SHA-256 keys sensitive to channel revision, voice, speed, and text', () => {
    const baseParams = {
      channelId: 'ch-1',
      revision: 1,
      voice: 'alloy',
      format: TtsAudioFormat.WAV,
      speed: 1,
      emotion: 'happy',
      text: '你好世界',
    }
    const baseKey = computeTtsCacheKey(baseParams)
    const sameKey = computeTtsCacheKey({ ...baseParams })
    const bumpedRevKey = computeTtsCacheKey({ ...baseParams, revision: 2 })
    const differentEmotionKey = computeTtsCacheKey({ ...baseParams, emotion: 'sad' })

    expect(baseKey).toBe(sameKey)
    expect(baseKey).toMatch(SHA256_HEX_PATTERN)
    expect(bumpedRevKey).not.toBe(baseKey)
    expect(differentEmotionKey).not.toBe(baseKey)
  })

  it('computes channel cache fingerprints sensitive to kind, endpoint, createdAt, and canonical configJson', () => {
    const baseChannel = {
      id: 'ch-fp',
      name: 'Fingerprint Channel',
      kind: TtsChannelKind.OPENAI_SPEECH,
      endpoint: 'https://api.openai.com/v1/audio/speech',
      format: TtsAudioFormat.WAV,
      enabled: true,
      configJson: JSON.stringify({ model: 'tts-1', voice: 'alloy' }),
      revision: 1,
      createdAt: INITIAL_CLOCK_MS,
      updatedAt: INITIAL_CLOCK_MS,
    }
    const reorderedConfigChannel = {
      ...baseChannel,
      configJson: JSON.stringify({ voice: 'alloy', model: 'tts-1' }),
    }
    const recreatedChannel = {
      ...baseChannel,
      createdAt: INITIAL_CLOCK_MS + CLOCK_STEP_MS,
    }
    const changedModelChannel = {
      ...baseChannel,
      configJson: JSON.stringify({ model: 'gpt-4o-mini-tts', voice: 'alloy' }),
    }
    const changedEndpointChannel = {
      ...baseChannel,
      endpoint: 'https://proxy.example.com/v1/audio/speech',
    }
    const changedKindChannel = {
      ...baseChannel,
      kind: TtsChannelKind.HTTP_TEMPLATE,
    }

    const baseFingerprint = computeChannelCacheFingerprint(baseChannel)
    expect(baseFingerprint).toMatch(SHA256_HEX_PATTERN)
    expect(computeChannelCacheFingerprint(reorderedConfigChannel)).toBe(baseFingerprint)
    expect(computeChannelCacheFingerprint(recreatedChannel)).not.toBe(baseFingerprint)
    expect(computeChannelCacheFingerprint(changedModelChannel)).not.toBe(baseFingerprint)
    expect(computeChannelCacheFingerprint(changedEndpointChannel)).not.toBe(baseFingerprint)
    expect(computeChannelCacheFingerprint(changedKindChannel)).not.toBe(baseFingerprint)
  })

  it('blocks path traversal and malformed keys via resolveSafeCacheFilePath', async () => {
    const cacheDir = await createTempCacheDir()
    const badKeys = [
      '../../etc/passwd',
      '../escape',
      'a'.repeat(SHORT_KEY_LENGTH),
      `${'a'.repeat(SHORT_KEY_LENGTH)}Z`,
      `${'a'.repeat(NULL_BYTE_KEY_PREFIX_LENGTH)}\0.wav`,
    ]

    for (const badKey of badKeys) {
      expect(() => resolveSafeCacheFilePath(cacheDir, badKey, TtsAudioFormat.WAV)).toThrowError(
        ElysiaError,
      )
      try {
        resolveSafeCacheFilePath(cacheDir, badKey, TtsAudioFormat.WAV)
      } catch (error: unknown) {
        expect(ElysiaError.is(error) && error.code).toBe(TtsErrorCode.CACHE_PATH_FORBIDDEN)
      }
    }
  })

  it('evicts least-recently-used entries by byte capacity and refreshes recency on get()', async () => {
    const cacheDir = await createTempCacheDir()
    let nowMs = INITIAL_CLOCK_MS
    const cache = new TtsDiskCache({
      cacheDir,
      maxCacheBytes: CACHE_BYTE_BUDGET_TWO_ITEMS,
      now: () => {
        nowMs += CLOCK_STEP_MS
        return nowMs
      },
    })
    await cache.init()

    const keyA = buildTestCacheKey('A')
    const keyB = buildTestCacheKey('B')
    const keyC = buildTestCacheKey('C')

    const pathA = await cache.put(
      keyA,
      TtsAudioFormat.WAV,
      createFilledBytes(CACHE_ENTRY_PAYLOAD_BYTES, FILL_BYTE_A),
    )
    const pathB = await cache.put(
      keyB,
      TtsAudioFormat.WAV,
      createFilledBytes(CACHE_ENTRY_PAYLOAD_BYTES, FILL_BYTE_B),
    )

    // Touch A so B becomes the least-recently-used item before writing C.
    expect(await cache.get(keyA, TtsAudioFormat.WAV)).toBe(pathA)
    const pathC = await cache.put(
      keyC,
      TtsAudioFormat.WAV,
      createFilledBytes(CACHE_ENTRY_PAYLOAD_BYTES, FILL_BYTE_C),
    )

    expect(await isFilePresent(pathA)).toBe(true)
    expect(await isFilePresent(pathB)).toBe(false)
    expect(await isFilePresent(pathC)).toBe(true)
    expect(await cache.get(keyB, TtsAudioFormat.WAV)).toBeNull()
    expect(new Uint8Array(await readFile(pathC))[0]).toBe(FILL_BYTE_C)

    const stats = cache.getStats()
    expect(stats.entryCount).toBe(MAX_ENTRIES_TWO)
    expect(stats.totalBytes).toBe(CACHE_ENTRY_PAYLOAD_BYTES * MAX_ENTRIES_TWO)
    expect(stats.totalBytes).toBeLessThanOrEqual(CACHE_BYTE_BUDGET_TWO_ITEMS)
  })

  it('evicts by entry count limit, cleans stale .tmp files, and rejects oversized/empty items', async () => {
    const cacheDir = await createTempCacheDir()
    const staleTempPath = path.join(cacheDir, '.stale.1234.tmp')
    await writeFile(staleTempPath, createFilledBytes(STALE_TEMP_BYTES, FILL_BYTE_A))

    const cache = new TtsDiskCache({
      cacheDir,
      maxCacheBytes: CACHE_BYTE_BUDGET_TWO_ITEMS,
      maxCacheEntries: MAX_ENTRIES_TWO,
    })
    await cache.init()
    expect(await isFilePresent(staleTempPath)).toBe(false)

    await expect(
      cache.put(
        buildTestCacheKey('empty', TtsAudioFormat.MP3),
        TtsAudioFormat.MP3,
        new Uint8Array(0),
      ),
    ).rejects.toMatchObject({ code: TtsErrorCode.CACHE_IO_ERROR })

    await expect(
      cache.put(
        buildTestCacheKey('huge', TtsAudioFormat.MP3),
        TtsAudioFormat.MP3,
        createFilledBytes(OVERSIZED_PAYLOAD_BYTES, FILL_BYTE_D),
      ),
    ).rejects.toMatchObject({ code: TtsErrorCode.CACHE_IO_ERROR })

    const keyOne = buildTestCacheKey('one', TtsAudioFormat.MP3)
    const keyTwo = buildTestCacheKey('two', TtsAudioFormat.MP3)
    const keyThree = buildTestCacheKey('three', TtsAudioFormat.MP3)
    for (const key of [keyOne, keyTwo, keyThree]) {
      await cache.put(key, TtsAudioFormat.MP3, createFilledBytes(SMALL_ENTRY_BYTES, FILL_BYTE_A))
    }

    expect(cache.getStats().entryCount).toBe(MAX_ENTRIES_TWO)
    expect(await cache.get(keyOne, TtsAudioFormat.MP3)).toBeNull()
    expect(await cache.get(keyTwo, TtsAudioFormat.MP3)).not.toBeNull()
    expect(await cache.get(keyThree, TtsAudioFormat.MP3)).not.toBeNull()

    const diskFiles = await readdir(cacheDir)
    expect(diskFiles.length).toBe(MAX_ENTRIES_TWO)
    expect(diskFiles.every((name) => !name.endsWith('.tmp'))).toBe(true)
  })

  it('canonicalizes symlinked cache directories via realpathSync so file paths match plugin-audio', async () => {
    const baseDir = await createTempCacheDir()
    const realTargetDir = path.join(baseDir, 'real-cache-root')
    const linkDir = path.join(baseDir, 'link-cache-root')
    await mkdir(realTargetDir, { recursive: true })
    await symlink(
      realTargetDir,
      linkDir,
      process.platform === 'win32' ? SYMLINK_TYPE_WIN32 : SYMLINK_TYPE_POSIX,
    )

    const canonicalRealRoot = realpathSync(realTargetDir)
    const nestedViaLink = path.join(linkDir, 'tts')
    const cache = new TtsDiskCache({ cacheDir: nestedViaLink })
    await cache.init()

    const expectedCanonicalDir = path.join(canonicalRealRoot, 'tts')
    expect(cache.directory).toBe(expectedCanonicalDir)

    const cacheKey = computeTtsCacheKey({
      channelId: 'ch-sym',
      revision: 1,
      voice: 'v',
      format: TtsAudioFormat.WAV,
      speed: 1,
      text: 'symlink canonical test',
    })
    const savedPath = await cache.put(
      cacheKey,
      TtsAudioFormat.WAV,
      createFilledBytes(SMALL_ENTRY_BYTES, FILL_BYTE_A),
    )
    expect(savedPath).toBe(path.join(expectedCanonicalDir, `${cacheKey}.wav`))
    expect(resolveSafeCacheFilePath(nestedViaLink, cacheKey, TtsAudioFormat.WAV)).toBe(savedPath)
  })
})
