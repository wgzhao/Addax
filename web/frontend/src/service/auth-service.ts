import Requests from '@/utils/requests';
import type {
  AuthMeResponse,
  ChangePasswordPayload,
  LoginPayload,
  LoginResponse,
  ServerUser,
  UpdateProfilePayload,
} from '@/types/user';

class AuthService {
  login(payload: LoginPayload): Promise<LoginResponse> {
    return Requests.post<LoginResponse>('/auth/login', payload);
  }

  me(): Promise<AuthMeResponse> {
    return Requests.get<AuthMeResponse>('/auth/me');
  }

  updateProfile(payload: UpdateProfilePayload): Promise<ServerUser> {
    return Requests.put<ServerUser>('/auth/profile', payload);
  }

  changePassword(payload: ChangePasswordPayload): Promise<{ updated: boolean }> {
    return Requests.post<{ updated: boolean }>('/auth/change-password', payload);
  }
}

export const authService = new AuthService();
export default authService;
