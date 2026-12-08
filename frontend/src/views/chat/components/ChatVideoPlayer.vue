<script setup lang="ts">
import { nextTick, onBeforeUnmount, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import { get } from '@/utils/request'

const props = defineProps<{ doc: string; video: string; muted?: boolean; resolveSource?: (doc: string, id: string, signal: AbortSignal) => Promise<string> }>()
const { t } = useI18n()
const player = ref<HTMLVideoElement>()
const url = ref('')
const failed = ref(false)
const loading = ref(false)
let controller: AbortController | undefined

async function load() {
  controller?.abort()
  const request = new AbortController()
  controller = request
  url.value = ''
  failed.value = false
  loading.value = true
  try {
    if (!props.doc || !/^[a-f0-9]{64}$/.test(props.video)) throw new Error('Invalid video reference')
    const address = props.resolveSource
      ? await props.resolveSource(props.doc, props.video, request.signal)
      : (await get<{data: {url: string}}>(
          '/api/v1/knowledge/' + encodeURIComponent(props.doc) + '/dingtalk-videos/' + props.video,
          { signal: request.signal },
        )).data.url
    if (request.signal.aborted) return
    const source = new URL(address)
    if (source.protocol !== 'https:') throw new Error('Invalid video address')
    url.value = source.href
    await nextTick()
    if (request.signal.aborted || !player.value) return
    // Browsers may require a gesture. The native play control remains available.
    await player.value.play().catch(() => {})
  } catch {
    if (!request.signal.aborted) failed.value = true
  } finally {
    if (!request.signal.aborted) loading.value = false
  }
}
watch(() => [props.doc, props.video], load, { immediate: true })
onBeforeUnmount(() => controller?.abort())
</script>

<template>
  <div class="chat-video-player">
    <div v-if="failed" role="alert">
      {{ t('knowledgeEditor.wikiBrowser.gallery.videoUnavailable') }}
      <t-button size="small" variant="text" @click="load">{{ t('common.retry') }}</t-button>
    </div>
    <video v-else-if="url" ref="player" :src="url" :muted="muted" playsinline controls @error="failed = true" />
    <t-loading v-else-if="loading" size="small" />
  </div>
</template>

<style scoped>
video { display: block; width: 100%; max-height: min(60vh, 32rem); background: #000; }
</style>
