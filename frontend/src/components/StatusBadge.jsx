import React from 'react';

export default function StatusBadge({ status, label }) {
  if (!status) return null;

  const raw = String(status).toUpperCase();
  let badgeClass = 'badge-info';

  if (raw === 'HEALTHY' || raw === 'COMPLETED' || raw === 'NORMAL' || raw === 'LOW' || raw === 'COMPLETED_CLEAN') {
    badgeClass = 'badge-healthy';
  } else if (raw === 'DEGRADED' || raw === 'MEDIUM' || raw === 'WARNING' || raw === 'COMPLETED_WITH_DISCREPANCIES') {
    badgeClass = 'badge-warning';
  } else if (raw === 'CRITICAL' || raw === 'FAILED' || raw === 'ALREADY_BREACHED') {
    badgeClass = 'badge-danger';
  } else if (raw === 'HIGH') {
    badgeClass = 'badge-high';
  }

  return (
    <span className={`badge ${badgeClass}`}>
      {label || status}
    </span>
  );
}
