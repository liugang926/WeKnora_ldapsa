<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { completeDingTalkMediaAuthorization } from '@/api/datasource'
import { consumeMediaGrant } from '@/utils/dingTalkMediaGrant'

const { t } = useI18n()
const outcome = ref<'pending' | 'success' | 'failed'>('pending')
onMounted(async () => {
  const query = new URLSearchParams(window.location.search)
  // Remove the one-time code and state from browser history before calling the API.
  window.history.replaceState(window.history.state, '', window.location.pathname)
  try {
    const grant = consumeMediaGrant(window.sessionStorage, query)
    if (grant && await completeDingTalkMediaAuthorization(grant.id, grant.code, grant.state) === 'authorized') {
      outcome.value = 'success'
      window.close()
      return
    }
  } catch {
    // The user can start a new flow from the original source editor.
  }
  outcome.value = 'failed'
})
</script>

<template>
  <main class="media-callback" aria-live="polite">
    <h1>{{ t('datasource.mediaGrant.title') }}</h1>
    <p v-if="outcome === 'pending'">{{ t('common.loading') }}</p>
    <p v-else-if="outcome === 'success'">{{ t('datasource.mediaGrant.done') }}</p>
    <p v-else>{{ t('datasource.mediaGrant.callbackFailed') }}</p>
  </main>
</template>

<style scoped>
.media-callback { max-width: 38rem; margin: 15vh auto; padding: 1.5rem; }
</style>
