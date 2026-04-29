import { create } from 'zustand';
import { signalApi } from '@/services/api';
import type { Signal, CrossSignal, StatsResponse } from '@/types';

interface SignalStore {
  // 数据
  signals: Signal[];
  crossSignals: CrossSignal[];
  stats: StatsResponse | null;
  symbols: string[];
  
  // 分页
  total: number;
  page: number;
  pageSize: number;
  
  // 筛选
  selectedSymbol: string | null;
  selectedType: string | null;
  
  // 加载状态
  loading: boolean;
  error: string | null;
  
  // Actions
  fetchSignals: (params?: { 
    symbol?: string; 
    resonance_type?: string;
    page?: number;
    page_size?: number;
  }) => Promise<void>;
  
  fetchCrossSignals: (params?: {
    symbol?: string;
    cross_type?: string;
    limit?: number;
  }) => Promise<void>;
  
  fetchStats: () => Promise<void>;
  
  fetchSymbols: () => Promise<void>;
  
  setSelectedSymbol: (symbol: string | null) => void;
  setSelectedType: (type: string | null) => void;
  setPage: (page: number) => void;
  
  refreshAll: () => Promise<void>;
}

export const useSignalStore = create<SignalStore>((set, get) => ({
  signals: [],
  crossSignals: [],
  stats: null,
  symbols: [],
  
  total: 0,
  page: 1,
  pageSize: 20,
  
  selectedSymbol: null,
  selectedType: null,
  
  loading: false,
  error: null,
  
  fetchSignals: async (params) => {
    set({ loading: true, error: null });
    try {
      const { page, pageSize, selectedSymbol, selectedType } = get();
      const data = await signalApi.getSignals({
        symbol: params?.symbol ?? selectedSymbol,
        resonance_type: params?.resonance_type ?? selectedType,
        page: params?.page ?? page,
        page_size: params?.page_size ?? pageSize,
      });
      set({ 
        signals: data.signals, 
        total: data.total,
        page: data.page,
        loading: false 
      });
    } catch (error) {
      set({ error: '获取信号列表失败', loading: false });
      console.error('fetchSignals error:', error);
    }
  },
  
  fetchCrossSignals: async (params) => {
    set({ loading: true, error: null });
    try {
      const data = await signalApi.getCrossSignals(params);
      set({ crossSignals: data.signals, loading: false });
    } catch (error) {
      set({ error: '获取交叉信号失败', loading: false });
      console.error('fetchCrossSignals error:', error);
    }
  },
  
  fetchStats: async () => {
    set({ loading: true, error: null });
    try {
      const data = await signalApi.getStats();
      set({ stats: data, loading: false });
    } catch (error) {
      set({ error: '获取统计数据失败', loading: false });
      console.error('fetchStats error:', error);
    }
  },
  
  fetchSymbols: async () => {
    try {
      const data = await signalApi.getSymbols();
      set({ symbols: data.symbols });
    } catch (error) {
      console.error('fetchSymbols error:', error);
    }
  },
  
  setSelectedSymbol: (symbol) => {
    set({ selectedSymbol: symbol, page: 1 });
    get().fetchSignals({ symbol });
  },
  
  setSelectedType: (type) => {
    set({ selectedType: type, page: 1 });
    get().fetchSignals({ resonance_type: type });
  },
  
  setPage: (page) => {
    set({ page });
    const { selectedSymbol, selectedType, pageSize } = get();
    get().fetchSignals({ symbol: selectedSymbol, resonance_type: selectedType, page, page_size: pageSize });
  },
  
  refreshAll: async () => {
    const { selectedSymbol, selectedType } = get();
    await Promise.all([
      get().fetchSignals({ symbol: selectedSymbol, resonance_type: selectedType }),
      get().fetchCrossSignals({ limit: 50 }),
      get().fetchStats(),
    ]);
  },
}));
