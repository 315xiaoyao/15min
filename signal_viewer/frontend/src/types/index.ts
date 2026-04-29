export interface Signal {
  symbol: string;
  cross_type: string;
  resonance_type: string;
  water_status: string;
  price: number;
  open_price: number;
  status: string;
  event_time: string;
  event_timestamp: number;
  ma5: number;
  ma10: number;
  ma60: number;
  dif: number;
  dea: number;
  history_type?: string;
  history_price?: number;
  history_time?: string;
}

export interface CrossSignal {
  type: string;
  symbol: string;
  price: number;
  open_price: number;
  status: string;
  event_time: string;
  event_timestamp: number;
  ma: Record<string, number>;
  macd: Record<string, number>;
}

export interface SignalListResponse {
  signals: Signal[];
  total: number;
  page: number;
  page_size: number;
}

export interface CrossSignalListResponse {
  signals: CrossSignal[];
  total: number;
}

export interface StatsResponse {
  total_signals: number;
  golden_signals: number;
  dead_signals: number;
  today_signals: number;
  top_symbols: Array<{ symbol: string; count: number }>;
}
