import React from 'react';
import { Database } from 'lucide-react';

export default function EmptyState({ title = 'No Data Available', message = 'No telemetry records were returned for this view.' }) {
  return (
    <div className="empty-state">
      <Database size={36} color="var(--text-light)" />
      <h3>{title}</h3>
      <p>{message}</p>
    </div>
  );
}
