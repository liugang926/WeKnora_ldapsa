<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import ChatVideoPlayer from './ChatVideoPlayer.vue'

type Video = { doc: string; id: string; name: string }
type Reference = { knowledge_id?: string; matched_videos?: { id: string; name: string }[] }
type ToolEvent = { type?: string; tool_name?: string; success?: boolean; pending?: boolean; tool_data?: { results?: Reference[] } }
const props = defineProps<{ references?: Reference[]; events?: ToolEvent[]; autoplay?: boolean }>()
const router = useRouter()
const videos = computed(() => {
  const unique = new Map<string, Video>()
  const references = [...(props.references || [])]
  // History reconstructs tool_data from the same persisted tool-call result.
  for (const event of props.events || []) {
    if (event.type !== 'tool_call' || event.pending || event.success === false) continue
    if (event.tool_name !== 'knowledge_search' && event.tool_name !== 'search_knowledge') continue
    if (Array.isArray(event.tool_data?.results)) references.push(...event.tool_data.results)
  }
  for (const ref of references) {
    if (!ref?.knowledge_id || !Array.isArray(ref.matched_videos)) continue
    for (const video of ref.matched_videos) {
      if (!video?.name || !/^[a-f0-9]{64}$/.test(video.id)) continue
      const key = ref.knowledge_id + ':' + video.id
      if (!unique.has(key)) unique.set(key, { ...video, doc: ref.knowledge_id })
    }
  }
  return [...unique.values()]
})
const selected = ref<Video>()
const muted = ref(true)
function choose(video: Video, automatic = false) {
  selected.value = video
  muted.value = automatic
}
function open(event: MouseEvent, video: Video) {
  if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey || event.button !== 0) return
  event.preventDefault()
  choose(video)
}
function href(video: Video) {
  return router.resolve({name: 'chatKnowledgeVideo', params: {doc: video.doc, video: video.id}}).href
}
let attempted = false
watch(() => [videos.value, props.autoplay], () => {
  if (selected.value && !videos.value.some(v => v.doc === selected.value!.doc && v.id === selected.value!.id)) {
    selected.value = undefined
  }
  if (!attempted && props.autoplay && videos.value.length) {
    attempted = true
    if (!document.hidden && !selected.value) choose(videos.value[0], true)
  }
}, { immediate: true })
</script>
<template>
  <div v-if="videos.length" class="chat-video-replies">
    <div v-for="v in videos" :key="v.doc + ':' + v.id">
      <a :href="href(v)" @click="open($event, v)"><t-icon name="play-circle" /> {{ v.name }}</a>
      <ChatVideoPlayer v-if="selected?.doc === v.doc && selected?.id === v.id"
        :doc="v.doc" :video="v.id" :muted="muted" />
    </div>
  </div>
</template>
<style scoped>
.chat-video-replies { display: grid; gap: .5rem; margin-block: .5rem; }
a { color: var(--td-brand-color); overflow-wrap: anywhere; }
</style>
