import axios from 'axios';
import type { 
  SignalListResponse, 
  CrossSignalListResponse, 
  StatsResponse 
} from '@/types';

const api = axios.create({
  baseURL: '/api/v1',
  timeout: 10000,
});

export const signalApi = {
  /**
   * 获取共振信号列表
   */
  getSignals: async (params?: {
    symbol?: string;
    resonance_type?: string;
    page?: number;
    page_size?: number;
  }) => {
    const response = await api.get<SignalListResponse>('/signals', { params });
    return response.data;
  },

  /**
   * 获取交叉信号列表
   */
  getCrossSignals: async (params?: {
    symbol?: string;
    cross_type?: string;
    limit?: number;
  }) => {
    const response = await api.get<CrossSignalListResponse>('/cross-signals', { params });
    return response.data;
  },

  /**
   * 获取统计数据
   */
  getStats: async () => {
    const response = await api.get<StatsResponse>('/stats');
    return response.data;
  },

  /**
   * 获取交易对列表
   */
  getSymbols: async () => {
    const response = await api.get<{ symbols: string[] }>('/symbols');
    return response.data;
  },

  /**
   * 健康检查
   */
  health: async () => {
    const response = await api.get('/health');
    return response.data;
  }
};

export default api;
