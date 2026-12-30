import Requests from '@/utils/requests';

export interface HealthResponse {
  status: string;
  version: string;
  uptimeSec: number;
  workerCount: number;
  timestampUnix: number;
}

class SystemService {
  health(): Promise<HealthResponse> {
    return Requests.get<HealthResponse>('/health');
  }
}

export const systemService = new SystemService();
export default systemService;
