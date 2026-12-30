<script setup lang="ts">
  import { computed } from 'vue';
  import { useRoute } from 'vue-router';
  import DefaultLayout from './layouts/DefaultLayout.vue';
  import LoginLayout from './layouts/LoginLayout.vue';
  import Notifier from './components/Notifier.vue';

  const route = useRoute();
  const layout = computed(() => {
    const layoutName = route.meta.layout || 'default';
    return layoutName === 'default' ? DefaultLayout : LoginLayout;
  });
</script>

<template>
  <component :is="layout">
    <router-view />
  </component>
  <Notifier />
</template>
