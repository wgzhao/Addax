import { createRouter, createWebHistory, type RouteRecordRaw } from 'vue-router';
import { routes as autoRoutes } from 'vue-router/auto-routes';
import { APP_NAME, APP_SUBTITLE } from '@/config/branding';
import { evaluateAuthGuard } from '@/router/auth-guard';
import { useAuthStore } from '@/stores/auth';

const routes = autoRoutes as unknown as RouteRecordRaw[];

routes.forEach(route => {
  if (route.path === '/login' || route.meta?.layout === 'login') {
    route.meta = { ...route.meta, layout: 'login' };
  } else {
    route.meta = { ...route.meta, layout: 'default' };
  }
});

routes.push({
  path: '/login',
  name: 'Login',
  component: () => import('@/views/login.vue'),
  meta: { layout: 'login', navHidden: true, title: '登录' },
});

routes.push({
  path: '/forbidden',
  name: 'Forbidden',
  component: () => import('@/views/forbidden.vue'),
  meta: { layout: 'default', navHidden: true, title: '无权访问' },
});

routes.push({
  path: '/:pathMatch(.*)*',
  name: 'NotFound',
  component: () => import('@/views/not-found.vue'),
  meta: { layout: 'default', navHidden: true, title: '页面不存在' },
});

const router = createRouter({
  history: createWebHistory(),
  routes,
});

router.beforeEach(to => evaluateAuthGuard(to, useAuthStore()));

router.afterEach(to => {
  const title = typeof to.meta.title === 'string' ? to.meta.title.trim() : '';
  document.title = title ? `${title} · ${APP_NAME}` : `${APP_NAME} · ${APP_SUBTITLE}`;
});

export default router;
