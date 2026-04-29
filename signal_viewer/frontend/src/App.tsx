import React, { useEffect } from 'react';
import { useSignalStore } from '@/store/store';
import StatsCard from '@/components/StatsCard';
import FilterBar from '@/components/FilterBar';
import SignalCard from '@/components/SignalCard';
import Pagination from '@/components/Pagination';

const App: React.FC = () => {
  const { 
    signals, 
    loading, 
    error, 
    fetchSignals, 
    fetchCrossSignals, 
    fetchStats, 
    fetchSymbols,
    refreshAll 
  } = useSignalStore();

  useEffect(() => {
    fetchSymbols();
    refreshAll();

    // 每30秒刷新一次
    const interval = setInterval(() => {
      refreshAll();
    }, 30000);

    return () => clearInterval(interval);
  }, []);

  return (
    <div className="min-h-screen bg-gray-100">
      {/* Header */}
      <header className="bg-white shadow-sm border-b">
        <div className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 py-4">
          <div className="flex items-center justify-between">
            <div className="flex items-center gap-3">
              <span className="text-3xl">📈</span>
              <div>
                <h1 className="text-2xl font-bold text-gray-900">15min 信号查看器</h1>
                <p className="text-sm text-gray-500">实时查看 MA/MACD 交叉共振信号</p>
              </div>
            </div>
            <div className="text-sm text-gray-500">
              自动刷新: 每30秒
            </div>
          </div>
        </div>
      </header>

      {/* Main Content */}
      <main className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 py-6">
        {/* Stats */}
        <div className="mb-6">
          <StatsCard />
        </div>

        {/* Filters */}
        <FilterBar />

        {/* Error */}
        {error && (
          <div className="card border-l-4 border-red-500 mb-4">
            <div className="flex items-center gap-2 text-red-600">
              <span>⚠️</span>
              <span>{error}</span>
            </div>
          </div>
        )}

        {/* Loading */}
        {loading && signals.length === 0 && (
          <div className="text-center py-12">
            <div className="inline-block animate-spin text-4xl mb-4">⏳</div>
            <p className="text-gray-500">加载中...</p>
          </div>
        )}

        {/* Signals Grid */}
        {!loading && signals.length > 0 && (
          <>
            <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-4">
              {signals.map((signal, index) => (
                <SignalCard key={`${signal.symbol}-${signal.event_timestamp}-${index}`} signal={signal} />
              ))}
            </div>
            <Pagination />
          </>
        )}

        {/* Empty State */}
        {!loading && signals.length === 0 && (
          <div className="card text-center py-12">
            <div className="text-6xl mb-4">📭</div>
            <h3 className="text-lg font-medium text-gray-900 mb-2">暂无信号</h3>
            <p className="text-gray-500">等待新的交叉共振信号...</p>
          </div>
        )}
      </main>

      {/* Footer */}
      <footer className="bg-white border-t mt-auto">
        <div className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 py-4">
          <div className="text-center text-sm text-gray-500">
            <p>Powered by 15min Quant Trading System</p>
          </div>
        </div>
      </footer>
    </div>
  );
};

export default App;
