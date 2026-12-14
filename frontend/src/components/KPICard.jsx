import React from 'react';

export default function KPICard({ label, value, subtext, icon: Icon, badge, color = 'primary' }) {
  return (
    <div className="kpi-card">
      <div className="kpi-header">
        <span className="kpi-label">{label}</span>
        {Icon && (
          <div className="kpi-icon-box" style={{ backgroundColor: `var(--${color}-light, var(--primary-light))`, color: `var(--${color}, var(--primary))` }}>
            <Icon size={18} />
          </div>
        )}
      </div>
      <div className="kpi-value">{value}</div>
      <div className="kpi-subtext">
        {badge}
        <span>{subtext}</span>
      </div>
    </div>
  );
}
