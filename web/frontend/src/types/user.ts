import type { Role } from '@/utils/roles';

export interface LoginPayload {
  username: string;
  password: string;
}

export interface ServerUser {
  id: string;
  username: string;
  role: Role;
  displayName?: string;
  email?: string;
  remark?: string;
  enabled: boolean;
  createdAt: number;
  updatedAt: number;
  lastLoginAt?: number;
  passwordChangedAt?: number;
}

export interface LoginResponse {
  token: string;
  expiresAt: number;
  user: ServerUser;
  operateSources: string[];
}

export interface AuthMeResponse {
  authEnabled: boolean;
  authenticated: boolean;
  user?: ServerUser;
  operateSources?: string[];
}

export interface UpdateProfilePayload {
  displayName?: string;
  email?: string;
  remark?: string;
}

export interface ChangePasswordPayload {
  oldPassword: string;
  newPassword: string;
}
