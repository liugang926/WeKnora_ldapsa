<script setup lang="ts">
import { ref } from 'vue'
import { useI18n } from 'vue-i18n'
import ImageGallery from './ImageGallery.vue'
import DingTalkVideoGallery from './DingTalkVideoGallery.vue'

defineProps<{knowledgeBaseId: string; canEdit?: boolean}>()
const emit = defineEmits<{(e:'open-source-doc', id:string): void}>()
const mode = ref<'images'|'videos'>('images')
const { t } = useI18n()
</script>
<template>
  <div class="media-gallery">
    <t-radio-group v-model="mode" class="media-switch" variant="default-filled">
      <t-radio-button value="images">{{ t('knowledgeEditor.wikiBrowser.gallery.allImages') }}</t-radio-button>
      <t-radio-button value="videos">{{ t('knowledgeEditor.wikiBrowser.gallery.videos') }}</t-radio-button>
    </t-radio-group>
    <ImageGallery v-if="mode === 'images'" :knowledge-base-id="knowledgeBaseId" :can-edit="canEdit" @open-source-doc="emit('open-source-doc', $event)" />
    <DingTalkVideoGallery v-else :key="knowledgeBaseId" :knowledge-base-id="knowledgeBaseId" @open-source-doc="emit('open-source-doc', $event)" />
  </div>
</template>
<style scoped>
.media-gallery { display: flex; flex: 1; flex-direction: column; min-height: 0; overflow: hidden; }
.media-switch { align-self: flex-start; margin: 10px 20px 0; flex: none; }
</style>
