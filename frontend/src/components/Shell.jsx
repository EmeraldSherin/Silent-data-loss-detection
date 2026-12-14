import { useEffect, useState } from 'react';
import { Link, NavLink, Outlet } from 'react-router-dom';
import { Activity, Search, TrendingUp, Network, Bell, ShieldAlert } from 'lucide-react';
import api from '../api.js';
import { useAsync, fmtDateTime } from '../hooks.js';
import { useDataset } from '../datasetContext.js';
import { useSource } from '../sourceContext.js';
import { Notice, Pill } from './ui.jsx';

const NAV = [
  { to: '/', label: 'Pipeline Health', icon: Activity, end: true },
  { to: '/failure-investigation', label: 'Failure Investigation', icon: Search },
  { to: '/reliability-forecast', label: 'Reliability Forecast', icon: TrendingUp },
  { to: '/impact-analysis', label: 'Impact Analysis & AI Insights', icon: Network },
];

function Sidebar() {
  return (
    <aside className="sidebar">
      <div className="brand">
        <span className="brand-mark"><ShieldAlert size={17} /></span>
        <span className="brand-name">Silent Data Loss<small>Detection & Forecasting</small></span>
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
  useEffect(() => {
    const t = setInterval(() => setTick((x) => x + 1), 60000);
    return () => clearInterval(t);
  }, []);
  const h = useAsync(api.health, `health-${tick}`);

  if (h.loading && !h.data) {
    return <span className="status"><span className="dot" />Checking…</span>;
  }
  if (h.error) {
    return (
      <span className="status" title={h.error.message}>
        <span className="dot dot-bad" />Disconnected
      </span>
    );
  }

  const file = String(h.data.database_file || '').split(/[\\/]/).pop();
  const mismatch = source.dbFile && file.toLowerCase() !== source.dbFile.toLowerCase();

  return (
    <span className="status" title={`API v${h.data.version} · ${h.data.database_file ?? ''}`}>
      <span className={`dot ${mismatch ? 'dot-warn' : 'dot-ok'}`} />
      <span>{mismatch ? 'Database mismatch' : 'Connected'}</span>
      <Pill tone={mismatch ? 'warn' : 'neutral'}>{file || 'unknown database'}</Pill>
      {mismatch && <span className="status-warn">Expected {source.dbFile}</span>}
    </span>
  );
}

function Notifications({ datasetFilter }) {
  const [open, setOpen] = useState(false);
  const dsParam = datasetFilter === 'ALL' ? undefined : datasetFilter;
  const a = useAsync(() => api.anomalies({ datasetName: dsParam, limit: 20 }), `bell-${datasetFilter}`);
  const items = Array.isArray(a.data) ? a.data : [];
  return (
    <div className="popover-root">
      <button
        type="button"
        className="icon-btn"
        aria-label={`Notifications, ${items.length} anomalies`}
        aria-expanded={open}
        onClick={() => setOpen(!open)}
      >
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
            {!a.loading && !a.error && items.length === 0 && <Notice kind="empty" title="No anomalies detected" />}
            {items.slice(0, 6).map((x) => (
              <Link
                key={x.anomaly_id}
                to={`/failure-investigation?incident=${encodeURIComponent(x.anomaly_id)}`}
                className="popover-item"
                onClick={() => setOpen(false)}
              >
                <span>
                  <strong>{x.title}</strong>
                  <small>{x.affected_entity?.split('/')[0]?.trim()} · {fmtDateTime(x.timestamp)}</small>
                </span>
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
  const {
    datasets,
    selectedFilter,
    select,
    loading,
    isAll,
    runs,
    runsLoading,
    selectedRunId,
    selectRun,
  } = useDataset();
  const { sources, source, select: selectSource } = useSource();
  return (
    <div className="topbar">
      <label className="field">
        <span>Dataset</span>
        <select value={selectedFilter ?? 'ALL'} onChange={(e) => select(e.target.value)} disabled={loading || datasets.length === 0}>
          <option value="ALL">All Datasets</option>
          {datasets.map((d) => (
            <option key={d.dataset_name} value={d.dataset_name}>{d.display_name}</option>
          ))}
        </select>
      </label>
      <label className="field">
        <span>Pipeline</span>
        <select
          className="pipeline-select"
          value={selectedRunId ?? 'ALL'}
          onChange={(e) => selectRun(e.target.value)}
          disabled={runsLoading && runs.length === 0}
        >
          <option value="ALL">All Pipelines ({runs.length})</option>
          {runs.map((r) => {
            const ds = r.canonical_dataset || r.dataset_name || '';
            return (
              <option key={r.run_id} value={r.run_id}>
                {r.run_id}{isAll && ds ? ` · ${ds}` : ''} ({r.status})
              </option>
            );
          })}
        </select>
      </label>
      <label className="field">
        <span>Source</span>
        <select value={source.id} onChange={(e) => selectSource(e.target.value)}>
          {sources.map((x) => (
            <option key={x.id} value={x.id}>{x.label}</option>
          ))}
        </select>
      </label>
      <div className="tb-spacer" />
      <SystemStatus />
      <Notifications datasetFilter={selectedFilter} />
    </div>
  );
}

export default function Shell() {
  return (
    <div className="app">
      <Sidebar />
      <div className="main-col">
        <TopBar />
        <main className="content"><Outlet /></main>
      </div>
    </div>
  );
}
