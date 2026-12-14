import { useEffect, useState } from 'react';
import { Link, NavLink, Outlet } from 'react-router-dom';
import { Activity, Search, TrendingUp, Network, Bell, Database } from 'lucide-react';
import api from '../api.js';
import { useAsync, fmtDateTime } from '../hooks.js';
import { useDataset } from '../datasetContext.js';
import { useSource } from '../sourceContext.js';
import { Notice, Pill } from './ui.jsx';

const NAV = [
  { to: '/', label: 'Pipeline health', icon: Activity, end: true },
  { to: '/failure-investigation', label: 'Failure investigation', icon: Search },
  { to: '/reliability-forecast', label: 'Reliability forecast', icon: TrendingUp },
  { to: '/impact-analysis', label: 'Impact analysis & AI insights', icon: Network },
];

function Sidebar() {
  return (
    <aside className="sidebar">
      <div className="brand">
        <span className="brand-mark"><Database size={16} /></span>
        <span className="brand-name">GovData<small>Observability</small></span>
      </div>
      <nav className="nav" aria-label="Primary">
        {NAV.map(({ to, label, icon: Icon, end }) => (
          <NavLink key={to} to={to} end={end} title={label}>
            <Icon size={18} /><span>{label}</span>
          </NavLink>
        ))}
      </nav>
    </aside>
  );
}

function SystemStatus() {
  const { source } = useSource();
  const [tick, setTick] = useState(0);
  useEffect(() => { const t = setInterval(() => setTick((x) => x + 1), 60000); return () => clearInterval(t); }, []);
  const h = useAsync(api.health, `health-${tick}`);
  if (h.loading && !h.data) return <span className="status"><span className="dot" />Checking…</span>;
  if (h.error) return <span className="status" title={h.error.message}><span className="dot dot-bad" />API unreachable</span>;
  const file = String(h.data.database_file || '').split(/[\\/]/).pop();
  const mismatch = source.dbFile && file.toLowerCase() !== source.dbFile.toLowerCase();
  return (
    <span className="status" title={`API v${h.data.version} · ${h.data.database_file ?? ''}`}>
      <span className="dot dot-ok" />API healthy
      <Pill tone={mismatch ? 'warn' : 'neutral'}>{file || 'unknown database'}</Pill>
      {mismatch && <span className="status-warn">Expected {source.dbFile}</span>}
      {h.data.is_test_database && <Pill tone="warn">Test database</Pill>}
    </span>
  );
}

function Notifications({ dataset }) {
  const [open, setOpen] = useState(false);
  const a = useAsync(() => api.anomalies({ datasetName: dataset, limit: 20 }), `bell-${dataset}`);
  const items = Array.isArray(a.data) ? a.data : [];
  return (
    <div className="popover-root">
      <button type="button" className="icon-btn" aria-label={`Notifications, ${items.length} anomalies`} aria-expanded={open} onClick={() => setOpen(!open)}>
        <Bell size={18} />
        {items.length > 0 && <span className="badge-count">{items.length}</span>}
      </button>
      {open && (
        <>
          <div className="popover-scrim" onClick={() => setOpen(false)} />
          <div className="popover" role="dialog" aria-label="Detected anomalies">
            <div className="popover-title">Detected anomalies</div>
            {a.loading && <Notice kind="loading" />}
            {a.error && <Notice kind="error">{a.error.message}</Notice>}
            {!a.loading && !a.error && items.length === 0 && <Notice kind="empty" title="No anomalies for this dataset" />}
            {items.slice(0, 5).map((x) => (
              <Link key={x.anomaly_id} to={`/failure-investigation?incident=${encodeURIComponent(x.anomaly_id)}`} className="popover-item" onClick={() => setOpen(false)}>
                <span><strong>{x.title}</strong><small>{fmtDateTime(x.timestamp)}</small></span>
                <Pill value={x.severity} />
              </Link>
            ))}
          </div>
        </>
      )}
    </div>
  );
}

function TopBar() {
  const { datasets, name, select, loading } = useDataset();
  const { sources, source, select: selectSource } = useSource();
  return (
    <div className="topbar">
      <label className="field">
        <span>Dataset</span>
        <select value={name ?? ''} onChange={(e) => select(e.target.value)} disabled={loading || datasets.length === 0}>
          {datasets.map((d) => <option key={d.dataset_name} value={d.dataset_name}>{d.display_name}</option>)}
        </select>
      </label>
      <label className="field">
        <span>Source</span>
        <select value={source.id} onChange={(e) => selectSource(e.target.value)}>
          {sources.map((x) => <option key={x.id} value={x.id}>{x.label}</option>)}
        </select>
      </label>
      <span className="tb-spacer" />
      <SystemStatus />
      <Notifications dataset={name} />
    </div>
  );
}

export default function Shell() {
  const { loading, error, name } = useDataset();
  return (
    <div className="app">
      <Sidebar />
      <div className="main-col">
        <TopBar />
        <main className="content">
          {loading && <Notice kind="loading" title="Loading datasets…" />}
          {error && <Notice kind="error" title="Cannot load datasets">{error.message}</Notice>}
          {!loading && !error && name && <Outlet />}
        </main>
      </div>
    </div>
  );
}
