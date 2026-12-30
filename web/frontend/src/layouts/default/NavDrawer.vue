<template>
  <v-navigation-drawer
    v-if="open"
    v-model="open"
    temporary
    location="left"
    width="300"
    class="nav-drawer"
  >
    <div class="nav-drawer__header">
      <div class="nav-drawer__title">{{ APP_NAME }}</div>
      <v-btn
        variant="text"
        icon="mdi-close"
        size="small"
        aria-label="关闭导航菜单"
        @click="open = false"
      />
    </div>

    <v-list nav density="comfortable" class="nav-drawer__list">
      <template v-for="item in items" :key="item.title">
        <v-list-item
          v-if="!item.children"
          :to="item.path"
          :title="item.title"
          :prepend-icon="item.icon"
          :active="isPathActive(item.path)"
          @click="close"
        />
        <v-list-group v-else :value="item.title">
          <template #activator="{ props }">
            <v-list-item v-bind="props" :title="item.title" :active="isMenuActive(item)" />
          </template>
          <v-list-item
            v-for="child in item.children"
            :key="`${item.title}-${child.title}`"
            :title="child.title"
            :prepend-icon="child.icon || 'mdi-chevron-right'"
            :active="isPathActive(child.path)"
            :to="child.path ? { path: child.path } : undefined"
            @click="close"
          />
        </v-list-group>
      </template>
    </v-list>
  </v-navigation-drawer>
</template>

<script setup lang="ts">
  import { useRoute } from 'vue-router';
  import { APP_NAME } from '@/config/branding';
  import {
    isMenuActive as isMenuActiveFor,
    isPathActive as isPathActiveFor,
    type NavItem,
  } from '@/config/navigation';

  const open = defineModel<boolean>({ required: true });
  defineProps<{ items: NavItem[] }>();

  const route = useRoute();

  const isPathActive = (path?: string) => isPathActiveFor(route.path, path);
  const isMenuActive = (item: NavItem) => isMenuActiveFor(route.path, item);

  const close = () => {
    open.value = false;
  };
</script>

<style scoped>
  .nav-drawer__header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    padding: 12px 12px 12px 16px;
  }

  .nav-drawer__title {
    font-size: 15px;
    font-weight: 600;
    letter-spacing: 0.2px;
  }

  .nav-drawer__list {
    padding-top: 4px;
  }
</style>
