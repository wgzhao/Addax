<script setup lang="ts">
  import Topbar from './default/Topbar.vue';
  import Footer from './default/Footer.vue';
</script>

<template>
  <v-app>
    <v-layout>
      <a class="skip-link" href="#main-content">跳到主内容</a>
      <Topbar />
      <v-main id="main-content" class="layout-main" tabindex="-1">
        <div class="layout-content">
          <router-view />
        </div>
        <Footer />
      </v-main>
    </v-layout>
  </v-app>
</template>

<style scoped>
  .layout-main {
    display: flex;
    flex-direction: column;
    min-height: 100vh;
    background: rgb(var(--v-theme-background));
  }

  .layout-content {
    flex: 1 0 auto;
    min-width: 0;
  }

  .layout-main:focus {
    outline: none;
  }
</style>
