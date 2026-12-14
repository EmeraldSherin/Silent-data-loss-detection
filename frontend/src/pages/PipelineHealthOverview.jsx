import React, { useEffect, useState } from 'react';
import {
  Activity,
  CheckCircle,
  AlertTriangle,
  XCircle,
  Database,
  ShieldCheck,
  TrendingUp,
  Clock,
  ArrowRight,
} from 'lucide-react';
import {
  ResponsiveContainer,
  LineChart,
  Line,
  BarChart,
  Bar,
  XAxis,
  YAxis,
  Tooltip,
  CartesianGrid,
  Legend,
  PieChart,
  Pie,
  Cell,
} from 'recharts';
import api from '../api';
import KPICard from '../components/KPICard';
import StatusBadge from '../components/StatusBadge';
import LoadingState from '../components/LoadingState';
import ErrorBanner from '../components/ErrorBanner';
import EmptyState from '../components/EmptyState';

export default function PipelineHealthOverview({ selectedDataset = 'canonical_hospital_directory', selectedRunId, onSelectRun }) {
  const [overview, setOverview] = useState(null);
  const [runs, setRuns] = useState([]);
  const [stageBreakdown, setStageBreakdown] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);

  const fetchData = async () => {
    setLoading(true);
    setError(null);
    try {
      const [ovData, runsData] = await Promise.all([
        api.overview(selectedDataset),
        api.runs(selectedDataset),
      ]);
      setOverview(ovData);
      setRuns(runsData);
    } catch (err) {
      setError(err.message);
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    fetchData();
  }, [selectedDataset]);

  useEffect(() => {
    if (selectedRunId) {
      api.stageBreakdown(selectedRunId)
        .then(setStageBreakdown)
        .catch(() => setStageBreakdown(null));
    }
  }, [selectedRunId]);

  if (loading) return <LoadingState message="Loading GovData pipeline health telemetry..." />;
  if (error) return <ErrorBanner error={error} onRetry={fetchData} />;
  if (!overview) return <EmptyState title="No Pipeline Overview Data" />;

  // Chart data: runs trend (chronological order)
  const runsChronological = [...runs].reverse().slice(-15);
  const trendData = runsChronological.map((r, i) => ({
    name: r.run_id.slice(-8),
    run_id: r.run_id,
    loss_rate: r.loss_rate_pct,
    dqi: r.dqi_approx,
    missing: r.missing,
  }));

  // Donut data for run distribution
  const statusPieData = [
    { name: 'Clean Success', value: overview.successful_runs, color: '#10b981' },
    { name: 'Degraded / Loss', value: overview.degraded_runs, color: '#f59e0b' },
    { name: 'Execution Failed', value: overview.failed_runs, color: '#ef4444' },
  ].filter(d => d.value > 0);

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 24 }}>
      {/* Page Header */}
      <div className="page-header">
        <div>
          <h1 className="page-title">Pipeline Health Overview</h1>
          <p className="page-subtitle">
            Executive telemetry, cryptographic ledger reconciliation, and data quality indices across OpenHIE pipeline runs.
          </p>
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          <span style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>Reconciliation:</span>
          <StatusBadge status={overview.reconciliation_status} label={overview.reconciliation_status.replace(/_/g, ' ')} />
          <button onClick={fetchData} className="btn-secondary" style={{ padding: '6px 12px' }}>
            Refresh Telemetry
          </button>
        </div>
      </div>

      {/* KPI Cards Row */}
      <div className="kpi-grid">
        <KPICard
          label="Pipeline Status"
          value={overview.pipeline_status}
          icon={overview.pipeline_status === 'HEALTHY' ? CheckCircle : AlertTriangle}
          color={overview.pipeline_status === 'HEALTHY' ? 'success' : (overview.pipeline_status === 'DEGRADED' ? 'warning' : 'danger')}
          badge={<StatusBadge status={overview.pipeline_status} />}
          subtext={`Latest Run: ${overview.latest_run_id ? overview.latest_run_id.slice(0, 16) + '...' : 'N/A'}`}
        />
        <KPICard
          label="Data Quality Index"
          value={`${overview.data_quality_index}%`}
          icon={ShieldCheck}
          color="info"
          subtext={`Target threshold: >= 95.0%`}
        />
        <KPICard
          label="Observed Loss Rate"
          value={`${overview.loss_rate_pct}%`}
          icon={TrendingUp}
          color={overview.loss_rate_pct === 0 ? 'success' : (overview.loss_rate_pct < 5 ? 'warning' : 'danger')}
          subtext={`${overview.total_missing_records?.toLocaleString()} total records dropped`}
        />
        <KPICard
          label="Records Persisted"
          value={overview.total_persisted_records?.toLocaleString()}
          icon={Database}
          color="primary"
          subtext={`Expected: ${overview.total_expected_records?.toLocaleString()} records`}
        />
        <KPICard
          label="Quarantined Records"
          value={overview.total_quarantined_records?.toLocaleString()}
          icon={Activity}
          color="warning"
          subtext="Validation rules triggered"
        />
        <KPICard
          label="Execution Runs"
          value={overview.total_runs}
          icon={Clock}
          color="primary"
          subtext={`${overview.successful_runs} clean, ${overview.degraded_runs} degraded`}
        />
      </div>

      {/* Charts Row */}
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(460px, 1fr))', gap: 20 }}>
        {/* Trend Chart */}
        <div className="card">
          <div className="card-header">
            <div>
              <div className="card-title">
                <TrendingUp size={18} color="var(--primary)" />
                Historical Loss Rate & DQI Progression
              </div>
              <div className="card-subtitle">Last 15 completed pipeline executions (chronological)</div>
            </div>
          </div>
          <div style={{ width: '100%', height: 260 }}>
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={trendData} margin={{ top: 10, right: 20, left: -10, bottom: 0 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" vertical={false} />
                <XAxis dataKey="name" tick={{ fontSize: 11, fill: '#64748b' }} />
                <YAxis tick={{ fontSize: 11, fill: '#64748b' }} domain={[0, 100]} />
                <Tooltip
                  contentStyle={{ backgroundColor: '#ffffff', borderRadius: 8, border: '1px solid #cbd5e1', fontSize: 12 }}
                  formatter={(val, name) => [`${val}%`, name === 'loss_rate' ? 'Loss Rate' : 'DQI']}
                />
                <Legend wrapperStyle={{ fontSize: 12 }} />
                <Line type="monotone" dataKey="dqi" name="Data Quality Index" stroke="#2563eb" strokeWidth={2.5} dot={{ r: 3 }} />
                <Line type="monotone" dataKey="loss_rate" name="Loss Rate (%)" stroke="#ef4444" strokeWidth={2} dot={{ r: 3 }} />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>

        {/* Stage Waterfall for Selected Run */}
        <div className="card">
          <div className="card-header">
            <div>
              <div className="card-title">
                <Activity size={18} color="var(--primary)" />
                Stage Continuity Waterfall
              </div>
              <div className="card-subtitle">
                {selectedRunId ? `Record volume across stages for ${selectedRunId}` : 'Select a run from the sidebar'}
              </div>
            </div>
            {selectedRunId && (
              <span style={{ fontSize: '0.72rem', background: 'var(--bg-muted)', padding: '2px 8px', borderRadius: 4, fontWeight: 600 }}>
                {selectedRunId.slice(0, 18)}...
              </span>
            )}
          </div>
          <div style={{ width: '100%', height: 260 }}>
            {stageBreakdown && stageBreakdown.stages && stageBreakdown.stages.length > 0 ? (
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={stageBreakdown.stages} margin={{ top: 10, right: 10, left: -10, bottom: 0 }}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" vertical={false} />
                  <XAxis dataKey="stage" tick={{ fontSize: 10, fill: '#64748b' }} />
                  <YAxis tick={{ fontSize: 11, fill: '#64748b' }} />
                  <Tooltip
                    contentStyle={{ backgroundColor: '#ffffff', borderRadius: 8, border: '1px solid #cbd5e1', fontSize: 12 }}
                    formatter={(val) => [val.toLocaleString(), 'Records Processed']}
                  />
                  <Bar dataKey="count" fill="#2563eb" radius={[4, 4, 0, 0]} />
                </BarChart>
              </ResponsiveContainer>
            ) : (
              <div className="empty-state" style={{ height: '100%', padding: 20 }}>
                <p>No stage-level event breakdown found for run <code>{selectedRunId}</code>.</p>
              </div>
            )}
          </div>
        </div>
      </div>

      {/* Historical Execution Ledger Table */}
      <div className="card">
        <div className="card-header">
          <div>
            <div className="card-title">
              <Database size={18} color="var(--primary)" />
              Pipeline Execution Ledger
            </div>
            <div className="card-subtitle">Historical cryptographic ledger snapshots from SQLite destination lakehouse</div>
          </div>
          <span style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>
            Total Records Persisted: <strong>{overview.total_persisted_records?.toLocaleString()}</strong>
          </span>
        </div>

        <div className="table-responsive">
          <table className="gov-table">
            <thead>
              <tr>
                <th>Execution Run ID</th>
                <th>Source System</th>
                <th>Status</th>
                <th>Expected</th>
                <th>Persisted</th>
                <th>Quarantined</th>
                <th>Missing</th>
                <th>Loss Rate</th>
                <th>DQI</th>
                <th>Action</th>
              </tr>
            </thead>
            <tbody>
              {runs.slice(0, 15).map((r) => {
                const isSelected = selectedRunId === r.run_id;
                return (
                  <tr key={r.run_id} className={isSelected ? 'selected' : ''}>
                    <td>
                      <code style={{ fontSize: '0.8rem', fontWeight: 600, color: 'var(--primary)' }}>
                        {r.run_id}
                      </code>
                    </td>
                    <td>{r.source_system}</td>
                    <td><StatusBadge status={r.status} /></td>
                    <td>{r.expected?.toLocaleString()}</td>
                    <td><strong>{r.persisted?.toLocaleString()}</strong></td>
                    <td style={{ color: r.rejected > 0 ? 'var(--warning-text)' : 'inherit' }}>
                      {r.rejected?.toLocaleString()}
                    </td>
                    <td style={{ color: r.missing > 0 ? 'var(--danger-text)' : 'inherit', fontWeight: r.missing > 0 ? 600 : 400 }}>
                      {r.missing?.toLocaleString()}
                    </td>
                    <td>
                      <span style={{ color: r.loss_rate_pct > 0 ? 'var(--danger-text)' : 'var(--success-text)', fontWeight: 600 }}>
                        {r.loss_rate_pct}%
                      </span>
                    </td>
                    <td>{r.dqi_approx}/100</td>
                    <td>
                      <button
                        onClick={() => onSelectRun && onSelectRun(r.run_id)}
                        className={isSelected ? 'btn-primary' : 'btn-secondary'}
                        style={{ padding: '3px 8px', fontSize: '0.75rem' }}
                      >
                        {isSelected ? 'Active' : 'Inspect'}
                      </button>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
