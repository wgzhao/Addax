import axios, {
  AxiosError,
  AxiosInstance,
  AxiosRequestConfig,
  AxiosResponse,
  InternalAxiosRequestConfig,
} from 'axios';
import { getActivePinia, setActivePinia } from 'pinia';
import pinia from '@/plugins/pinia';
import { useAuthStore } from '@/stores/auth';
import { notify } from '@/stores/notifier';

// Credential/probe endpoints handle 401 locally instead of triggering a session-expired redirect.
const SILENT_401_ENDPOINTS = ['/auth/login', '/auth/me'];

function isSilent401Request(url?: string): boolean {
  if (!url) return false;
  return SILENT_401_ENDPOINTS.some(endpoint => url.includes(endpoint));
}

function resolveTransportMessage(error: AxiosError): string {
  switch (error.code) {
    case AxiosError.ECONNABORTED:
    case AxiosError.ETIMEDOUT:
      return '请求超时，请稍后重试';
    case AxiosError.ERR_NETWORK:
      return '网络连接失败，请检查网络或后端服务是否可用';
    case AxiosError.ERR_CANCELED:
      return '请求已取消';
    default:
      return error.message;
  }
}

class Requests {
  private instance: AxiosInstance;
  private authStore: ReturnType<typeof useAuthStore>;

  constructor(baseURL: string, timeout = 30000) {
    if (!getActivePinia()) {
      setActivePinia(pinia);
    }
    this.authStore = useAuthStore(pinia);
    this.instance = axios.create({
      baseURL,
      timeout,
    });

    this.instance.interceptors.request.use(
      (config: InternalAxiosRequestConfig) => {
        const token = this.authStore.token;
        if (token) {
          config.headers.Authorization = `Bearer ${token}`;
        }
        return config;
      },
      error => Promise.reject(error)
    );

    this.instance.interceptors.response.use(
      (response: AxiosResponse) => response.data,
      (error: AxiosError) => {
        let message = '请求发生错误';

        if (error.response) {
          const { status, data } = error.response;
          const responseData: any = data;

          if (status === 401 && !isSilent401Request(error.config?.url)) {
            this.authStore.logout();
            if (this.authStore.authEnabled) {
              notify('登录已过期，请重新登录', 'warning');
              import('@/router').then(routerModule => {
                const current = routerModule.default.currentRoute?.value;
                if (current?.path !== '/login') {
                  routerModule.default.push({
                    path: '/login',
                    query: current?.fullPath ? { redirect: current.fullPath } : undefined,
                  });
                }
              });
            }
            return Promise.reject(new Error('登录已过期'));
          }

          if (typeof responseData === 'string' && responseData.trim()) {
            message = responseData;
          } else if (responseData?.error) {
            message = String(responseData.error);
          } else if (responseData?.message) {
            message = String(responseData.message);
          } else {
            message = `请求错误: ${status} ${error.response.statusText}`;
          }
        } else {
          message = resolveTransportMessage(error);
        }

        const err = new Error(message) as Error & { status?: number };
        err.status = error.response?.status;
        return Promise.reject(err);
      }
    );
  }

  get<T = any>(url: string, params?: any, config?: AxiosRequestConfig): Promise<T> {
    return this.instance.get<T>(url, { params, ...config }) as Promise<T>;
  }

  post<T = any>(url: string, data?: any, config?: AxiosRequestConfig): Promise<T> {
    return this.instance.post<T>(url, data, { ...config }) as Promise<T>;
  }

  put<T = any>(url: string, data?: any, config?: AxiosRequestConfig): Promise<T> {
    return this.instance.put<T>(url, data, { ...config }) as Promise<T>;
  }

  delete<T = any>(url: string, config?: AxiosRequestConfig): Promise<T> {
    return this.instance.delete<T>(url, { ...config }) as Promise<T>;
  }

  patch<T = any>(url: string, data?: any, config?: AxiosRequestConfig): Promise<T> {
    return this.instance.patch<T>(url, data, { ...config }) as Promise<T>;
  }
}

const baseURL = (import.meta.env.VITE_API_BASE_URL || '/api/v1').replace(/\/+$/, '');
export default new Requests(baseURL, 15000);
