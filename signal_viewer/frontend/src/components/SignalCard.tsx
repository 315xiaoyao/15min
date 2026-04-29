import React from 'react';
import type { Signal } from '@/types';

interface SignalCardProps {
  signal: Signal;
}

const SignalCard: React.FC<SignalCardProps> = ({ signal }) => {
  const isGolden = signal.resonance_type === 'golden';
  const isWater = signal.water_status === '水上';

  const getCrossTypeName = (type: string) => {
    switch (type) {
      case 'ma_golden':
        return 'MA金叉';
      case 'ma_dead':
        return 'MA死叉';
      case 'macd_golden':
        return 'MACD金叉';
      case 'macd_dead':
        return 'MACD死叉';
      default:
        return type;
    }
  };

  return (
    <div className={`card border-l-4 ${isGolden ? 'border-green-500' : 'border-red-500'} hover:shadow-lg transition-shadow`}>
      <div className="flex justify-between items-start mb-3">
        <div>
          <span className="inline-flex items-center">
            <span className="text-xl font-bold text-gray-800">{signal.symbol}</span>
            <span className={`ml-2 text-xs px-2 py-1 rounded-full ${isWater ? 'bg-blue-100 text-blue-600' : 'bg-gray-100 text-gray-600'}`}>
              {signal.water_status}
            </span>
          </span>
          <p className="text-sm text-gray-500">{signal.event_time}</p>
        </div>
        <span className={`text-2xl ${isGolden ? 'text-green-500' : 'text-red-500'}`}>
          {isGolden ? '🚀' : '⚠️'}
        </span>
      </div>

      <div className="grid grid-cols-2 gap-2 mb-3 text-sm">
        <div>
          <p className="text-gray-500">价格</p>
          <p className="font-semibold text-gray-800">${signal.price.toLocaleString()}</p>
        </div>
        <div>
          <p className="text-gray-500">开盘</p>
          <p className="font-semibold text-gray-800">${signal.open_price.toLocaleString()}</p>
        </div>
      </div>

      <div className="border-t pt-3">
        <div className="grid grid-cols-3 gap-2 text-xs mb-2">
          <div>
            <p className="text-gray-500">MA5</p>
            <p className="font-mono">{signal.ma5.toFixed(2)}</p>
          </div>
          <div>
            <p className="text-gray-500">MA10</p>
            <p className="font-mono">{signal.ma10.toFixed(2)}</p>
          </div>
          <div>
            <p className="text-gray-500">MA60</p>
            <p className="font-mono">{signal.ma60.toFixed(2)}</p>
          </div>
        </div>

        <div className="grid grid-cols-2 gap-2 text-xs">
          <div>
            <p className="text-gray-500">DIF</p>
            <p className="font-mono">{signal.dif.toFixed(4)}</p>
          </div>
          <div>
            <p className="text-gray-500">DEA</p>
            <p className="font-mono">{signal.dea.toFixed(4)}</p>
          </div>
        </div>
      </div>

      {signal.history_type && (
        <div className="mt-3 pt-3 border-t">
          <p className="text-xs text-gray-500 mb-1">共振配对</p>
          <div className="flex items-center justify-between text-xs">
            <span className="bg-gray-100 px-2 py-1 rounded">
              {getCrossTypeName(signal.cross_type)}
            </span>
            <span className="text-gray-400">→</span>
            <span className="bg-gray-100 px-2 py-1 rounded">
              {getCrossTypeName(signal.history_type)}
            </span>
          </div>
          {signal.history_price && (
            <p className="text-xs text-gray-400 mt-1">
              配对价格: ${signal.history_price.toLocaleString()} @ {signal.history_time}
            </p>
          )}
        </div>
      )}
    </div>
  );
};

export default SignalCard;
