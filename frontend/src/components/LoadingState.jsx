import React from 'react';

export default function LoadingState({ message = 'Loading pipeline telemetry...' }) {
  return (
    <div className="loading-box">
      <div className="spinner" />
      <span style={{ fontSize: '0.88rem', fontWeight: 500 }}>{message}</span>
    </div>
  );
}
