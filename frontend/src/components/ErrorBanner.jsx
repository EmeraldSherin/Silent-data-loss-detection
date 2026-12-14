import React from 'react';
import { AlertTriangle, RefreshCw } from 'lucide-react';

export default function ErrorBanner({ error, onRetry }) {
  if (!error) return null;

  return (
    <div className="alert-banner danger">
      <AlertTriangle size={20} style={{ flexShrink: 0, marginTop: 2 }} />
      <div style={{ flex: 1 }}>
        <strong>API Communication Error:</strong> {error}
        <div style={{ fontSize: '0.8rem', marginTop: 4, opacity: 0.9 }}>
          Ensure the FastAPI backend is running via <code>uvicorn backend.main:app --port 8000</code> or <code>start_backend.bat</code>.
        </div>
      </div>
      {onRetry && (
        <button
          onClick={onRetry}
          className="btn-secondary"
          style={{ padding: '4px 10px', fontSize: '0.78rem', marginLeft: 'auto' }}
        >
          <RefreshCw size={14} /> Retry
        </button>
      )}
    </div>
  );
}
