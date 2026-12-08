<script setup lang="ts">
import { computed, inject, nextTick, onBeforeUnmount, ref, shallowRef, watch } from 'vue'
import { routerKey } from 'vue-router'
import { locateVideoMentions, videoMounts } from './videoPlacement'
import ChatVideoPlayer from './ChatVideoPlayer.vue'

type Video = { doc: string; id: string; name: string }
type Reference = { knowledge_id?: string; matched_videos?: { id: string; name: string }[] }
type ToolEvent = { type?: string; tool_name?: string; success?: boolean; pending?: boolean; tool_data?: { results?: Reference[] } }
const props = defineProps<{ references?: Reference[]; events?: ToolEvent[]; autoplay?: boolean; resolveSource?: (doc: string, id: string, signal: AbortSignal) => Promise<string> }>()
const router = inject(routerKey, null)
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
const fallback = ref<HTMLElement>()
const targets = shallowRef(new Map<string, HTMLElement>())
const keyOf = (v: Video) => v.doc + ':' + v.id
let observer: MutationObserver | undefined
function clearTargets() {
  for (const host of targets.value.values()) host.remove()
  targets.value = new Map()
}
watch([fallback, videos], ([root, list]) => {
  observer?.disconnect()
  if (!root || !list.length) { clearTargets(); return }
  const body = root.previousElementSibling
  if (!(body instanceof HTMLElement) || !body.hasAttribute('data-chat-video-body')) {
    clearTargets()
    return
  }
  function place() {
    const blocks = locateVideoMentions(body as HTMLElement, list.map(v => v.name))
    const next = new Map<string, HTMLElement>()
    blocks.forEach((block, i) => {
      if (!block) return
      const key = keyOf(list[i])
      const host = targets.value.get(key) || document.createElement('span')
      host.setAttribute('data-inline-video-mount', '')
      host.style.display = 'block'
      videoMounts.add(host)
      if (host.parentElement !== block) block.appendChild(host)
      next.set(key, host)
    })
    for (const [key, host] of targets.value) if (!next.has(key)) host.remove()
    if (next.size !== targets.value.size || [...next].some(([k,h]) => targets.value.get(k) !== h))
      targets.value = next
  }
  place()
  // The typewriter patches the markdown independently of reference updates.
  observer = new MutationObserver(records => {
    if (records.some(record => !(record.target.parentElement?.closest('[data-inline-video-mount]') ||
        (record.target instanceof Element && record.target.closest('[data-inline-video-mount]'))))) place()
  })
  observer.observe(body, { childList: true, characterData: true, subtree: true })
}, { flush: 'post' })
onBeforeUnmount(() => { observer?.disconnect(); clearTargets() })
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
  return router?.resolve({name: 'chatKnowledgeVideo', params: {doc: video.doc, video: video.id}}).href
}
let attempted = false
watch(() => [videos.value, props.autoplay], async (_, __, onCleanup) => {
  if (selected.value && !videos.value.some(v => v.doc === selected.value!.doc && v.id === selected.value!.id)) {
    selected.value = undefined
  }
  if (!attempted && props.autoplay && videos.value.length) {
    let canceled = false
    onCleanup(() => { canceled = true })
    await nextTick()
    if (canceled || attempted) return
    attempted = true
    if (!document.hidden && !selected.value) choose(videos.value[0], true)
  }
}, { immediate: true, flush: 'post' })
</script>
<template>
  <div v-if="videos.length" ref="fallback" class="chat-video-replies">
    <Teleport v-for="v in videos" :key="keyOf(v)" :to="targets.get(keyOf(v)) || fallback" :disabled="!targets.has(keyOf(v))">
      <div class="chat-video-entry">
      <button v-if="resolveSource" type="button" class="embed-video-trigger" @click="choose(v)"><t-icon name="play-circle" /> {{ v.name }}</button>
      <a v-else :href="href(v)" @click="open($event, v)"><t-icon name="play-circle" /> {{ v.name }}</a>
      <ChatVideoPlayer v-if="selected?.doc === v.doc && selected?.id === v.id"
        :doc="v.doc" :video="v.id" :muted="muted" :resolve-source="resolveSource" />
      </div>
    </Teleport>
  </div>
</template>
<style scoped>
.chat-video-replies { display: grid; gap: .5rem; margin-block: .5rem; }
.chat-video-replies:empty { display: none; }
.chat-video-entry { margin-block: .4rem; }
.embed-video-trigger { padding: 0; border: 0; background: none; cursor: pointer; text-align: start; font: inherit; }
a, .embed-video-trigger { color: var(--td-brand-color); overflow-wrap: anywhere; }
</style>
