import React from 'react';
import { useSignalStore } from '@/store/store';

const StatsCard: React.FC = () => {
  const { stats } = useSignalStore();

  if (!stats) {
    return (
      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-4">
        {[1, 2, 3, 4].map((i) => (
          <div key={i} className="card animate-pulse">
            <div className="h-24 bg-gray-200 rounded"></div>
          </div>
        ))}
      </div>
    );
  }

  return (
    <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-4">
      <div className="card border-l-4 border-blue-500">
        <div className="flex justify-between items-start">
          <div>
            <p className="text-gray-500 text-sm">总信号</p>
            <p className="text-2xl font-bold text-gray-800">{stats.total_signals}</p>
          </div>
          <div className="bg-blue-100 p-2 rounded-full">
            <span className="text-blue-600">📊</span>
          </div>
        </div>
      </div>

      <div className="card border-l-4 border-green-500">
        <div className="flex justify-between items-start">
          <div>
            <p className="text-gray-500 text-sm">金叉信号</p>
            <p className="text-2xl font-bold text-green-600">{stats.golden_signals}</p>
          </div>
          <div className="bg-green-100 p-2 rounded-full">
            <span className="text-green-600">🚀</span>
          </div>
        </div>
      </div>

      <div className="card border-l-4 border-red-500">
        <div className="flex justify-between items-start">
          <div>
            <p className="text-gray-500 text-sm">死叉信号</p>
            <p className="text-2xl font-bold text-red-600">{stats.dead_signals}</p>
          </div>
          <div className="bg-red-100 p-2 rounded-full">
            <span className="text-red-600">📉</span>
          </div>
        </div>
      </div>

      <div className="card border-l-4 border-yellow-500">
        <div className="flex justify-between items-start">
          <div>
            <p className="text-gray-500 text-sm">今日信号</p>
            <p className="text-2xl font-bold text-yellow-600">{stats.today_signals}</p>
          </div>
          <div className="bg-yellow-100 p-2 rounded-full">
            <span className="text-yellow-600">☀️</span>
          </div>
        </div>
      </div>
    </div>
  );
};

export default StatsCard;
