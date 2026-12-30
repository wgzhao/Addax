import { createApp } from 'vue';
import { registerPlugins } from '@/plugins';
import pinia from '@/plugins/pinia';
import { useAuthStore } from '@/stores/auth';
import { useThemeStore } from '@/stores/theme-store';
import App from './App.vue';

const app = createApp(App);

registerPlugins(app);

const authStore = useAuthStore(pinia);
authStore.loadTokenFromStorage();
void authStore.loadCurrentUser();

const themeStore = useThemeStore(pinia);
themeStore.initTheme();

app.mount('#app');
