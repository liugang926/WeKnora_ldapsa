<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { getDingTalkMediaStatus, startDingTalkMediaAuthorization, type DingTalkMediaStatus } from '@/api/datasource'
import { mediaCallbackPath, prepareMediaGrant } from '@/utils/dingTalkMediaGrant'

const props = defineProps<{ sourceId: string }>()
const emit = defineEmits<{ pending: [value: boolean] }>()
const { t } = useI18n()
const status = ref<DingTalkMediaStatus | 'loading' | 'unavailable'>('loading')
const notice = ref<'blocked' | 'failed' | ''>('')
const waiting = ref(false)
const redirectURI = window.location.origin + mediaCallbackPath
let popup: Window | null = null
let timer: number | undefined
let readVersion = 0
let active = true

async function readStatus() {
  const version = ++readVersion
  try {
    const saved = await getDingTalkMediaStatus(props.sourceId)
    if (active && version === readVersion) {
      status.value = ['authorized', 'reauthorize', 'unconfigured'].includes(saved) ? saved : 'unavailable'
    }
  } catch {
    if (active && version === readVersion) status.value = 'unavailable'
  }
}

function releaseWindow() {
  window.clearInterval(timer)
  timer = undefined
  popup = null
  waiting.value = false
  emit('pending', false)
}

async function authorize() {
  if (waiting.value) return
  notice.value = ''
  const child = window.open('about:blank', '_blank', 'popup,width=640,height=760')
  if (!child) {
    notice.value = 'blocked'
    return
  }
  popup = child
  waiting.value = true
  emit('pending', true)
  try {
    child.opener = null
    const { authorization_url, state } = await startDingTalkMediaAuthorization(props.sourceId, redirectURI)
    if (!active || child.closed || popup !== child) return
    // Open in a separate tab so the source draft and its selected resources survive OAuth.
    child.location.replace(prepareMediaGrant(child.sessionStorage, props.sourceId, state, authorization_url))
  } catch {
    if (active && popup === child) notice.value = 'failed'
    child.close()
  } finally {
    if (active && popup === child) {
      if (child.closed) releaseWindow()
      else timer = window.setInterval(() => {
        if (child.closed) {
          releaseWindow()
          void readStatus()
        }
      }, 700)
    }
  }
}

function cancel() {
  popup?.close()
  releaseWindow()
  void readStatus()
}

onMounted(() => {
  void readStatus()
  window.addEventListener('focus', readStatus)
})
onBeforeUnmount(() => {
  active = false
  window.removeEventListener('focus', readStatus)
  popup?.close()
  releaseWindow()
})
</script>

<template>
  <div aria-live="polite">
    <p v-if="status === 'loading'">{{ t('common.loading') }}</p>
    <p v-else-if="status === 'unavailable'">{{ t('datasource.mediaGrant.unavailable') }}</p>
    <p v-else-if="status === 'authorized'">{{ t('datasource.mediaGrant.authorized') }}</p>
    <p v-else-if="status === 'reauthorize'">{{ t('datasource.mediaGrant.expired') }}</p>
    <p v-else>{{ t('datasource.mediaGrant.required') }}</p>
    <template v-if="waiting">
      <p>{{ t('datasource.mediaGrant.waiting') }}</p>
      <t-button size="small" variant="outline" @click="cancel">{{ t('common.cancel') }}</t-button>
    </template>
    <t-button v-else-if="status === 'unavailable'" size="small" variant="outline" @click="readStatus">
      {{ t('common.retry') }}
    </t-button>
    <t-button v-else-if="status !== 'loading'" size="small" variant="outline" @click="authorize">
      {{ status === 'unconfigured' ? t('datasource.mediaGrant.authorize') : t('datasource.mediaGrant.reauthorize') }}
    </t-button>
    <p v-if="notice === 'blocked'" role="alert">{{ t('datasource.mediaGrant.blocked') }}</p>
    <p v-if="notice === 'failed'" role="alert">{{ t('datasource.mediaGrant.failed') }}</p>
    <p v-if="status === 'unconfigured' || status === 'reauthorize' || notice === 'failed'">
      {{ t('datasource.mediaGrant.redirectHint') }} <code>{{ redirectURI }}</code>
    </p>
  </div>
</template>
