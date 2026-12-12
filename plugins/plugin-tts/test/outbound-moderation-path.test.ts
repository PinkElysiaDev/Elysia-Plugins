import { DatabaseService, SQLITE_MEMORY_PATH } from '@elysia-ai/database'
import {
  type Context,
  createKernel,
  ElysiaRootConfigSchema,
  LogLevel,
  RootChildGroup,
  Service,
  ShutdownReason,
} from '@elysia-ai/kernel'
import { ProtocolService } from '@elysia-ai/protocol'
import {
  FilterServiceImpl,
  I18nServiceImpl,
  IdentityServiceImpl,
  PermissionServiceImpl,
  RuntimeServiceImpl,
} from '@elysia-ai/runtime'
import { createTempWorkspace } from '@elysia-ai/test-utils'
import { describe, expect, it } from 'vitest'
import {
  createTtsPlugin,
  type TtsAudioFormat,
  TtsChannelKind,
  type TtsDriver,
  type TtsService,
} from '../src/index.ts'

describe('plugin-tts outbound moderation path tests (R4-N9)', () => {
  it('redacts secrets and drops blocked speech via ctx.runtime.moderateOutboundText before sentence splitting and driver synthesis', async () => {
    const workspace = await createTempWorkspace({ prefix: 'elysia-tts-mod-' })
    const synthesizedTexts: string[] = []
    let moderationAction: 'redact' | 'block' = 'redact'

    class OutboundConfigService extends Service {
      static readonly provide = 'config' as const
      constructor(ownerCtx: Context) {
        super(ownerCtx, 'config')
      }
      getSnapshot() {
        return Object.freeze({
          rev: 1,
          path: 'inline',
          data: ElysiaRootConfigSchema.parse({
            database: { dialect: 'sqlite', url: SQLITE_MEMORY_PATH },
            runtime: {
              outbound: {
                redactSecrets: true,
                moderationAction,
                blockedKeywords: ['SECRET_TRIGGER'],
                replacementText: '[SAFE]',
              },
            },
          }),
        })
      }
    }

    const fakeDriver: TtsDriver = {
      kind: TtsChannelKind.OPENAI_SPEECH,
      resolveVoice: () => 'alloy',
      async synthesize(req) {
        synthesizedTexts.push(req.text)
        return {
          audioBytes: new Uint8Array([0x52, 0x49, 0x46, 0x46]),
          format: req.format as TtsAudioFormat,
        }
      },
    }

    const kernel = await createKernel({
      rootDir: workspace.rootDir,
      logLevel: LogLevel.ERROR,
      logDestination: { write() {} },
    })

    try {
      await kernel.mountRootChild(RootChildGroup.CONTROL_PLANE, OutboundConfigService)
      await kernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService)
      await kernel.mountRootChild(RootChildGroup.BUSINESS, ProtocolService)
      await kernel.mountRootChild(RootChildGroup.BUSINESS, IdentityServiceImpl)
      await kernel.mountRootChild(RootChildGroup.BUSINESS, PermissionServiceImpl)
      await kernel.mountRootChild(RootChildGroup.BUSINESS, FilterServiceImpl)
      await kernel.mountRootChild(RootChildGroup.BUSINESS, I18nServiceImpl)
      await kernel.mountRootChild(RootChildGroup.BUSINESS, RuntimeServiceImpl)

      let playbackSeq = 0
      const audioSink = {
        async play() {
          playbackSeq += 1
          return { playbackId: `pb-${String(playbackSeq)}` }
        },
        async stop() {},
      }

      await kernel.mountRootChild(
        RootChildGroup.BUSINESS,
        createTtsPlugin({
          rootDir: workspace.rootDir,
          driverOverrides: { [TtsChannelKind.OPENAI_SPEECH]: fakeDriver },
          audioSink,
        }),
        { activeChannelId: 'ch-mod' },
      )

      const tts = kernel.root.get('tts', true) as TtsService
      await tts.createChannel(
        {
          id: 'ch-mod',
          name: 'Moderation Test Channel',
          kind: TtsChannelKind.OPENAI_SPEECH,
          endpoint: 'https://api.openai.com/v1/audio/speech',
          format: 'mp3',
          enabled: true,
          config: { voice: 'alloy', model: 'tts-1', apiKey: `${'$'}{secret:openai_key}` },
        },
        { role: 'owner', userId: 'owner-1' },
      )

      // 1. Redact mode: secrets and blocked keywords are scrubbed BEFORE reaching synthesize() / driver.
      const redactedSynth = await tts.synthesize({
        text: 'Hello sk-topsecret1234567890abcd and SECRET_TRIGGER!',
      })
      expect(redactedSynth.text).toBe('Hello and [SAFE]!')
      expect(redactedSynth.text).not.toContain('sk-topsecret')
      expect(redactedSynth.text).not.toContain('SECRET_TRIGGER')
      expect(synthesizedTexts[0]).toBe('Hello and [SAFE]!')

      // 2. Block mode on speak(): utterance is dropped before sentence splitting or queuing.
      moderationAction = 'block'
      const blockedSpeak = await tts.speak({
        text: 'Sentence one. SECRET_TRIGGER leaks here. Sentence three.',
      })
      expect(blockedSpeak).toEqual({ utteranceId: '', queuedSentences: 0 })
      expect(synthesizedTexts).toHaveLength(1)
    } finally {
      await kernel.shutdown({ reason: ShutdownReason.MANUAL })
      await workspace.cleanup()
    }
  })
})
