import React from 'react';
import { useSignalStore } from '@/store/store';

const FilterBar: React.FC = () => {
  const { 
    symbols, 
    selectedSymbol, 
    selectedType, 
    setSelectedSymbol, 
    setSelectedType,
    refreshAll 
  } = useSignalStore();

  return (
    <div className="card mb-4">
      <div className="flex flex-wrap gap-4 items-center justify-between">
        <div className="flex flex-wrap gap-4 items-center">
          <div>
            <label className="block text-sm font-medium text-gray-700 mb-1">交易对</label>
            <select
              value={selectedSymbol || ''}
              onChange={(e) => setSelectedSymbol(e.target.value || null)}
              className="px-3 py-2 border border-gray-300 rounded-md focus:outline-none focus:ring-2 focus:ring-blue-500"
            >
              <option value="">全部</option>
              {symbols.map((symbol) => (
                <option key={symbol} value={symbol}>{symbol}</option>
              ))}
            </select>
          </div>

          <div>
            <label className="block text-sm font-medium text-gray-700 mb-1">信号类型</label>
            <select
              value={selectedType || ''}
              onChange={(e) => setSelectedType(e.target.value || null)}
              className="px-3 py-2 border border-gray-300 rounded-md focus:outline-none focus:ring-2 focus:ring-blue-500"
            >
              <option value="">全部</option>
              <option value="golden">金叉</option>
              <option value="dead">死叉</option>
            </select>
          </div>
        </div>

        <button
          onClick={() => refreshAll()}
          className="btn btn-primary flex items-center gap-2"
        >
          <span>🔄</span>
          刷新
        </button>
      </div>
    </div>
  );
};

export default FilterBar;
