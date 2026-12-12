import { realpathSync } from 'node:fs'
import { mkdir, mkdtemp, readdir, readFile, rm, stat, symlink, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { ElysiaError } from '@elysia-ai/kernel'
import { afterEach, describe, expect, it } from 'vitest'
import {
  computeTtsCacheKey,
  resolveSafeCacheFilePath,
  sanitizeTtsText,
  splitTtsSentences,
  TtsAudioFormat,
  TtsDiskCache,
  TtsErrorCode,
} from '../src/index.ts'

const TEMP_DIR_PREFIX = 'elysia-tts-cache-test-'
const MAX_TRUNCATED_LENGTH = 12
const SHORT_SENTENCE_LIMIT = 14
const CACHE_BYTE_BUDGET_TWO_ITEMS = 220
const CACHE_ENTRY_PAYLOAD_BYTES = 100
const OVERSIZED_PAYLOAD_BYTES = 260
const MAX_ENTRIES_TWO = 2
const INITIAL_CLOCK_MS = 1_735_000_000_000
const CLOCK_STEP_MS = 1_000
const FILL_BYTE_A = 0x41
const FILL_BYTE_B = 0x42
const FILL_BYTE_C = 0x43
const FILL_BYTE_D = 0x44

const createdTempDirs: string[] = []

async function createTempCacheDir(): Promise<string> {
  const dir = await mkdtemp(path.join(os.tmpdir(), TEMP_DIR_PREFIX))
  createdTempDirs.push(dir)
  return dir
}

function makeBytes(length: number, fillByte: number): Uint8Array {
  return new Uint8Array(length).fill(fillByte)
}

async function isFilePresent(filePath: string): Promise<boolean> {
  try {
    const info = await stat(filePath)
    return info.isFile()
  } catch {
    return false
  }
}

afterEach(async () => {
  while (createdTempDirs.length > 0) {
    const dir = createdTempDirs.pop()
    if (dir !== undefined) {
      await rm(dir, { recursive: true, force: true })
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
    expect(segments.length).toBeGreaterThanOrEqual(3)
    for (const segment of segments) {
      expect(Array.from(segment).length).toBeLessThanOrEqual(SHORT_SENTENCE_LIMIT)
    }
  })
})

describe('TtsDiskCache (SHA-256 atomic writes, path containment, and LRU eviction)', () => {
  it('computes deterministic SHA-256 keys sensitive to channel revision, voice, speed, and text', () => {
    const baseKey = computeTtsCacheKey({
      channelId: 'ch-1',
      revision: 1,
      voice: 'alloy',
      format: TtsAudioFormat.WAV,
      speed: 1,
      emotion: 'happy',
      text: '你好世界',
    })
    const sameKey = computeTtsCacheKey({
      channelId: 'ch-1',
      revision: 1,
      voice: 'alloy',
      format: TtsAudioFormat.WAV,
      speed: 1,
      emotion: 'happy',
      text: '你好世界',
    })
    const bumpedRevKey = computeTtsCacheKey({
      channelId: 'ch-1',
      revision: 2,
      voice: 'alloy',
      format: TtsAudioFormat.WAV,
      speed: 1,
      emotion: 'happy',
      text: '你好世界',
    })
    const differentEmotionKey = computeTtsCacheKey({
      channelId: 'ch-1',
      revision: 1,
      voice: 'alloy',
      format: TtsAudioFormat.WAV,
      speed: 1,
      emotion: 'sad',
      text: '你好世界',
    })

    expect(baseKey).toBe(sameKey)
    expect(baseKey).toMatch(/^[0-9a-f]{64}$/)
    expect(bumpedRevKey).not.toBe(baseKey)
    expect(differentEmotionKey).not.toBe(baseKey)
  })

  it('blocks path traversal and malformed keys via resolveSafeCacheFilePath', async () => {
    const cacheDir = await createTempCacheDir()
    const badKeys = [
      '../../etc/passwd',
      '../escape',
      'a'.repeat(63),
      `${'a'.repeat(63)}Z`,
      `${'a'.repeat(60)}\0.wav`,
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

    const keyA = computeTtsCacheKey({
      channelId: 'ch',
      revision: 1,
      voice: 'v',
      format: TtsAudioFormat.WAV,
      speed: 1,
      text: 'A',
    })
    const keyB = computeTtsCacheKey({
      channelId: 'ch',
      revision: 1,
      voice: 'v',
      format: TtsAudioFormat.WAV,
      speed: 1,
      text: 'B',
    })
    const keyC = computeTtsCacheKey({
      channelId: 'ch',
      revision: 1,
      voice: 'v',
      format: TtsAudioFormat.WAV,
      speed: 1,
      text: 'C',
    })

    const pathA = await cache.put(
      keyA,
      TtsAudioFormat.WAV,
      makeBytes(CACHE_ENTRY_PAYLOAD_BYTES, FILL_BYTE_A),
    )
    const pathB = await cache.put(
      keyB,
      TtsAudioFormat.WAV,
      makeBytes(CACHE_ENTRY_PAYLOAD_BYTES, FILL_BYTE_B),
    )

    // Touch A so B becomes the least-recently-used item before writing C.
    expect(await cache.get(keyA, TtsAudioFormat.WAV)).toBe(pathA)
    const pathC = await cache.put(
      keyC,
      TtsAudioFormat.WAV,
      makeBytes(CACHE_ENTRY_PAYLOAD_BYTES, FILL_BYTE_C),
    )

    expect(await isFilePresent(pathA)).toBe(true)
    expect(await isFilePresent(pathB)).toBe(false)
    expect(await isFilePresent(pathC)).toBe(true)
    expect(await cache.get(keyB, TtsAudioFormat.WAV)).toBeNull()
    expect(new Uint8Array(await readFile(pathC))[0]).toBe(FILL_BYTE_C)

    const stats = cache.getStats()
    expect(stats.entryCount).toBe(2)
    expect(stats.totalBytes).toBe(CACHE_ENTRY_PAYLOAD_BYTES * 2)
    expect(stats.totalBytes).toBeLessThanOrEqual(CACHE_BYTE_BUDGET_TWO_ITEMS)
  })

  it('evicts by entry count limit, cleans stale .tmp files, and rejects oversized/empty items', async () => {
    const cacheDir = await createTempCacheDir()
    const staleTempPath = path.join(cacheDir, '.stale.1234.tmp')
    await writeFile(staleTempPath, makeBytes(16, FILL_BYTE_A))

    const cache = new TtsDiskCache({
      cacheDir,
      maxCacheBytes: CACHE_BYTE_BUDGET_TWO_ITEMS,
      maxCacheEntries: MAX_ENTRIES_TWO,
    })
    await cache.init()
    expect(await isFilePresent(staleTempPath)).toBe(false)

    await expect(
      cache.put(
        computeTtsCacheKey({
          channelId: 'ch',
          revision: 1,
          voice: 'v',
          format: TtsAudioFormat.MP3,
          speed: 1,
          text: 'empty',
        }),
        TtsAudioFormat.MP3,
        new Uint8Array(0),
      ),
    ).rejects.toMatchObject({ code: TtsErrorCode.CACHE_IO_ERROR })

    await expect(
      cache.put(
        computeTtsCacheKey({
          channelId: 'ch',
          revision: 1,
          voice: 'v',
          format: TtsAudioFormat.MP3,
          speed: 1,
          text: 'huge',
        }),
        TtsAudioFormat.MP3,
        makeBytes(OVERSIZED_PAYLOAD_BYTES, FILL_BYTE_D),
      ),
    ).rejects.toMatchObject({ code: TtsErrorCode.CACHE_IO_ERROR })

    const texts = ['one', 'two', 'three'] as const
    const keys = texts.map((text) =>
      computeTtsCacheKey({
        channelId: 'ch',
        revision: 1,
        voice: 'v',
        format: TtsAudioFormat.MP3,
        speed: 1,
        text,
      }),
    )
    for (const key of keys) {
      await cache.put(key, TtsAudioFormat.MP3, makeBytes(32, FILL_BYTE_A))
    }

    expect(cache.getStats().entryCount).toBe(MAX_ENTRIES_TWO)
    expect(await cache.get(keys[0] ?? '', TtsAudioFormat.MP3)).toBeNull()
    expect(await cache.get(keys[1] ?? '', TtsAudioFormat.MP3)).not.toBeNull()
    expect(await cache.get(keys[2] ?? '', TtsAudioFormat.MP3)).not.toBeNull()

    const diskFiles = await readdir(cacheDir)
    expect(diskFiles.length).toBe(MAX_ENTRIES_TWO)
    expect(diskFiles.every((name) => !name.endsWith('.tmp'))).toBe(true)
  })

  it('canonicalizes symlinked cache directories via realpathSync so file paths match plugin-audio', async () => {
    const baseDir = await createTempCacheDir()
    const realTargetDir = path.join(baseDir, 'real-cache-root')
    const linkDir = path.join(baseDir, 'link-cache-root')
    await mkdir(realTargetDir, { recursive: true })
    await symlink(realTargetDir, linkDir, process.platform === 'win32' ? 'junction' : 'dir')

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
    const savedPath = await cache.put(cacheKey, TtsAudioFormat.WAV, makeBytes(32, FILL_BYTE_A))
    expect(savedPath).toBe(path.join(expectedCanonicalDir, `${cacheKey}.wav`))
    expect(resolveSafeCacheFilePath(nestedViaLink, cacheKey, TtsAudioFormat.WAV)).toBe(savedPath)
  })
})
