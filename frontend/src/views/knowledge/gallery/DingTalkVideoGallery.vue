<script setup lang="ts">
import { onMounted, onBeforeUnmount, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { get } from '@/utils/request'
import { listKnowledgeFiles } from '@/api/knowledge-base'
import EmptyState from '@/components/EmptyState.vue'

const props = defineProps<{knowledgeBaseId: string}>()
const emit = defineEmits<{(e:'open-source-doc', id:string): void}>()
const { t } = useI18n()
const ns = 'knowledgeEditor.wikiBrowser.gallery'
type Video = { id: string; name: string; doc: string; title: string }
type DocumentRow = { id: string; title: string; metadata?: { adoc_video_attachments?: string } }
const videos = ref<Video[]>([])
const loading = ref(false)
const failed = ref(false)
const more = ref(false)
const selected = ref<Video>()
const mediaURL = ref('')
const playbackFailed = ref(false)
const controller = new AbortController()
let page = 1

async function load() {
  if (loading.value) return
  loading.value = true
  failed.value = false
  try {
    const result = await listKnowledgeFiles(props.knowledgeBaseId, {
      has_dingtalk_videos: true, page, page_size: 24, parse_status: 'completed',
    }, { signal: controller.signal })
    const batch: Video[] = []
    for (const doc of (result.data || []) as DocumentRow[]) {
      const assets: unknown = JSON.parse(doc.metadata?.adoc_video_attachments || '[]')
      if (!Array.isArray(assets)) continue
      for (const asset of assets) {
        if (asset && typeof asset.name === 'string' && typeof asset.id === 'string' && /^[a-f0-9]{64}$/.test(asset.id)) {
          batch.push({ id: asset.id, name: asset.name, doc: doc.id, title: doc.title })
        }
      }
    }
    videos.value.push(...batch)
    more.value = page++ * 24 < result.total
  } catch {
    if (!controller.signal.aborted) failed.value = true
  } finally {
    loading.value = false
  }
}
async function play(video: Video) {
  selected.value = video
  mediaURL.value = ''
  playbackFailed.value = false
  try {
    const result = await get<{data:{url:string}}>(
      '/api/v1/knowledge/' + encodeURIComponent(video.doc) + '/dingtalk-videos/' + video.id,
      { signal: controller.signal },
    )
    if (selected.value?.id === video.id && selected.value?.doc === video.doc) mediaURL.value = result.data.url
  } catch {
    if (selected.value?.id === video.id && selected.value?.doc === video.doc) playbackFailed.value = true
  }
}
function close() {
  selected.value = undefined
  mediaURL.value = ''
  playbackFailed.value = false
}
onMounted(load)
onBeforeUnmount(() => { controller.abort(); close() })
</script>
<template>
  <section class="video-gallery">
    <div class="video-grid">
      <article v-for="v in videos" :key="v.doc + v.id">
        <button class="video-entry" type="button" @click="play(v)"><t-icon name="play-circle" size="24px" />{{ v.name }}</button>
        <button class="source" type="button" @click="emit('open-source-doc', v.doc)">{{ v.title }}</button>
      </article>
    </div>
    <t-loading v-if="loading" size="small" />
    <div v-else-if="failed" role="alert">{{ t(ns + '.videoUnavailable') }} <t-button @click="load">{{ t('common.retry') }}</t-button></div>
    <EmptyState v-else-if="!videos.length" icon="video" :title="t(ns + '.emptyVideos')" />
    <t-button v-else-if="more" variant="text" @click="load">{{ t('common.loadMore') }}</t-button>
    <t-dialog :visible="!!selected" :header="selected?.name" :footer="false" width="min(880px, 94vw)" @close="close">
      <video v-if="mediaURL && !playbackFailed" :key="mediaURL" :src="mediaURL" controls autoplay playsinline @error="playbackFailed = true" />
      <div v-else-if="playbackFailed" role="alert">
        {{ t(ns + '.videoUnavailable') }}
        <t-button v-if="selected" @click="play(selected)">{{ t('common.retry') }}</t-button>
      </div>
      <t-loading v-else size="small" />
    </t-dialog>
  </section>
</template>
<style scoped>
.video-gallery { padding: 20px; overflow: auto; }
.video-grid { display: grid; grid-template-columns: repeat(auto-fill,minmax(230px,1fr)); gap: 12px; }
article { display: grid; align-content: start; gap: 8px; padding: 14px; border: 1px solid var(--td-border-level-1-color); border-radius: var(--app-radius-md); }
button { background: none; border: none; padding: 4px; color: inherit; text-align: start; cursor: pointer; overflow-wrap: anywhere; }
.video-entry { display: flex; align-items: center; gap: 8px; font: inherit; font-weight: 600; }
.source { color: var(--td-text-color-secondary); }
video { display: block; width: 100%; max-height: 70vh; background: black; }
</style>
