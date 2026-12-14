import React, { useEffect, useState } from 'react';
import {
  TrendingUp,
  Target,
  Award,
  AlertTriangle,
  Clock,
  Sliders,
  CheckCircle2,
  Info,
  Calendar,
} from 'lucide-react';
import {
  ResponsiveContainer,
  LineChart,
  Line,
  XAxis,
  YAxis,
  Tooltip,
  CartesianGrid,
  Legend,
  ReferenceLine,
} from 'recharts';
import api from '../api';
import KPICard from '../components/KPICard';
import StatusBadge from '../components/StatusBadge';
import LoadingState from '../components/LoadingState';
import ErrorBanner from '../components/ErrorBanner';
import EmptyState from '../components/EmptyState';

export default function TimeToThresholdReliability({ selectedDataset = 'canonical_hospital_directory' }) {
  const [horizon, setHorizon] = useState(30);
  const [forecast, setForecast] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);

  const fetchForecast = async (h, datasetName = selectedDataset) => {
    setLoading(true);
    setError(null);
    try {
      const data = await api.forecasting(h, datasetName);
      setForecast(data);
    } catch (err) {
      setError(err.message);
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    fetchForecast(horizon, selectedDataset);
  }, [horizon, selectedDataset]);

  if (loading && !forecast) return <LoadingState message="Training Holt Exponential Smoothing & Linear models..." />;
  if (error) return <ErrorBanner error={error} onRetry={() => fetchForecast(horizon, selectedDataset)} />;
  if (!forecast) return <EmptyState title="No Forecast Telemetry Available" />;

  // Chart data: Projected Values
  const chartData = (forecast.projected_values || []).map((p) => ({
    step: `+${p.step}`,
    projected: p.loss_rate_pct,
    dqi: p.dqi,
    low_thresh: 1.0,
    med_thresh: 3.0,
    high_thresh: 5.0,
    crit_thresh: 10.0,
  }));

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 24 }}>
      {/* Page Header */}
      <div className="page-header">
        <div>
          <h1 className="page-title">Time-to-Threshold & Reliability Forecasting</h1>
          <p className="page-subtitle">
            Dataset: <code>{forecast.dataset_name || selectedDataset}</code> &nbsp;|&nbsp; DQI Source: <code>{forecast.dqi_source || 'DQI_PROXY'}</code> &nbsp;|&nbsp; Severity: <strong>{forecast.current_severity || 'N/A'}</strong> &nbsp;|&nbsp; Model Refit on Full History: <code>{forecast.refitted_on_full_series ? 'YES' : 'NO'}</code>
            {forecast.original_source_dqi != null && (
              <> &nbsp;|&nbsp; Source DQI: <code>{forecast.original_source_dqi}</code> &nbsp;|&nbsp; Pipeline DQI: <code>{forecast.current_pipeline_dqi ?? forecast.current_dqi}</code></>
            )}
          </p>
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: 12 }}>
          <span style={{ fontSize: '0.8rem', fontWeight: 600, color: 'var(--text-secondary)' }}>
            Projection Horizon: <strong>{horizon} runs</strong>
          </span>
          <input
            type="range"
            min="10"
            max="50"
            step="5"
            value={horizon}
            onChange={(e) => setHorizon(Number(e.target.value))}
            style={{ width: 140, cursor: 'pointer' }}
          />
        </div>
      </div>

      {/* KPI Cards Row */}
      <div className="kpi-grid">
        <KPICard
          label="Forecaster Status"
          value={forecast.status}
          icon={Clock}
          color={forecast.status === 'FORECASTED' ? 'success' : 'warning'}
          badge={<StatusBadge status={forecast.status} />}
          subtext={`${forecast.series_length} historical runs analyzed`}
        />
        <KPICard
          label="Winning Model"
          value={forecast.winning_model}
          icon={Award}
          color="primary"
          badge={<span className="badge badge-info">Lower RMSE</span>}
          subtext="Chronological 80/20 split (no lookahead bias)"
        />
        <KPICard
          label="Primary Model (Holt) RMSE"
          value={forecast.primary_eval ? `${forecast.primary_eval.rmse}` : 'N/A'}
          icon={TrendingUp}
          color="info"
          subtext={`MAE: ${forecast.primary_eval?.mae ?? 'N/A'} | Test N: ${forecast.primary_eval?.test_size ?? 0}`}
        />
        <KPICard
          label="Baseline (Linear) RMSE"
          value={forecast.baseline_eval ? `${forecast.baseline_eval.rmse}` : 'N/A'}
          icon={Target}
          color="primary"
          subtext={`MAE: ${forecast.baseline_eval?.mae ?? 'N/A'} | Test N: ${forecast.baseline_eval?.test_size ?? 0}`}
        />
      </div>

      {/* Threshold Breach Estimates Grid */}
      <div className="card">
        <div className="card-header">
          <div>
            <div className="card-title">
              <Target size={18} color="var(--primary)" />
              Configured Threshold Breach Projections
            </div>
            <div className="card-subtitle">
              Calculated forward run steps before data loss crosses operational thresholds (5.0% = initial CRITICAL severity boundary; 10.0% = higher escalation threshold)
            </div>
          </div>
          <span style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>
            Current Loss Rate: <strong style={{ color: forecast.current_loss_rate_pct > 0 ? 'var(--danger)' : 'var(--success-text)' }}>{forecast.current_loss_rate_pct}%</strong>
          </span>
        </div>

        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(220px, 1fr))', gap: 16 }}>
          {(forecast.threshold_estimates || []).map((est, idx) => {
            let statusBadge = <span className="badge badge-healthy">SAFE WITHIN {horizon} RUNS</span>;
            let helperText = `Loss trajectory stays below ${est.threshold_value}%`;

            if (est.already_breached) {
              statusBadge = <span className="badge badge-danger">ALREADY BREACHED</span>;
              helperText = `Current loss (${forecast.current_loss_rate_pct}%) >= ${est.threshold_value}%`;
            } else if (est.within_horizon) {
              statusBadge = <span className="badge badge-warning">BREACH IN ~{est.estimated_runs_to_breach} RUNS</span>;
              helperText = `Projected to cross threshold at run step +${est.estimated_runs_to_breach}`;
            }

            return (
              <div
                key={idx}
                style={{
                  border: '1px solid var(--border-light)',
                  borderRadius: 8,
                  padding: '14px 16px',
                  backgroundColor: 'var(--bg-muted)',
                  display: 'flex',
                  flexDirection: 'column',
                  gap: 8,
                }}
              >
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                  <span style={{ fontWeight: 700, fontSize: '0.9rem', color: 'var(--text-primary)' }}>
                    {est.threshold_name} ({est.threshold_value}%)
                  </span>
                </div>
                <div>{statusBadge}</div>
                <div style={{ fontSize: '0.75rem', color: 'var(--text-muted)' }}>
                  {helperText}
                </div>
              </div>
            );
          })}
        </div>
      </div>

      {/* Trajectory Forecast Chart */}
      <div className="card">
        <div className="card-header">
          <div>
            <div className="card-title">
              <TrendingUp size={18} color="var(--primary)" />
              Projected Loss Rate Trajectory (Next {horizon} Runs)
            </div>
            <div className="card-subtitle">
              Forecast generated by {forecast.winning_model} with SLA threshold boundary benchmarks
            </div>
          </div>
        </div>

        <div style={{ width: '100%', height: 320 }}>
          <ResponsiveContainer width="100%" height="100%">
            <LineChart data={chartData} margin={{ top: 15, right: 25, left: -5, bottom: 0 }}>
              <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" vertical={false} />
              <XAxis dataKey="step" tick={{ fontSize: 11, fill: '#64748b' }} />
              <YAxis tick={{ fontSize: 11, fill: '#64748b' }} domain={[0, 'auto']} />
              <Tooltip
                contentStyle={{ backgroundColor: '#ffffff', borderRadius: 8, border: '1px solid #cbd5e1', fontSize: 12 }}
                formatter={(val, name) => [`${val}%`, name]}
              />
              <Legend wrapperStyle={{ fontSize: 12 }} />
              <Line type="monotone" dataKey="projected" name="Projected Loss Rate (%)" stroke="#2563eb" strokeWidth={3} dot={{ r: 2 }} />
              <ReferenceLine y={1.0} stroke="#10b981" strokeDasharray="3 3" label={{ value: 'LOW (1%)', fill: '#059669', fontSize: 10 }} />
              <ReferenceLine y={3.0} stroke="#f59e0b" strokeDasharray="3 3" label={{ value: 'MEDIUM (3%)', fill: '#d97706', fontSize: 10 }} />
              <ReferenceLine y={5.0} stroke="#f97316" strokeDasharray="3 3" label={{ value: 'CRITICAL ONSET (5%)', fill: '#ea580c', fontSize: 10 }} />
              <ReferenceLine y={10.0} stroke="#ef4444" strokeDasharray="3 3" label={{ value: 'ESCALATION (10%)', fill: '#dc2626', fontSize: 10 }} />
            </LineChart>
          </ResponsiveContainer>
        </div>
      </div>

      {/* Executive Forecaster Narrative */}
      {forecast.narrative && (
        <div className="card" style={{ borderLeft: '4px solid var(--info)' }}>
          <div className="card-header" style={{ marginBottom: 8 }}>
            <div className="card-title" style={{ fontSize: '0.95rem' }}>
              <Info size={16} color="var(--info)" />
              Forecaster Diagnostic Narrative
            </div>
          </div>
          <p style={{ fontSize: '0.88rem', color: 'var(--text-secondary)', lineHeight: 1.6 }}>
            {forecast.narrative}
          </p>

          {forecast.limitation_notes && forecast.limitation_notes.length > 0 && (
            <div style={{ marginTop: 12, paddingTop: 10, borderTop: '1px solid var(--border-light)' }}>
              <span style={{ fontSize: '0.75rem', fontWeight: 600, color: 'var(--text-muted)' }}>Limitation Notes:</span>
              <ul style={{ paddingLeft: 18, marginTop: 4, fontSize: '0.78rem', color: 'var(--text-muted)' }}>
                {forecast.limitation_notes.map((note, idx) => (
                  <li key={idx}>{note}</li>
                ))}
              </ul>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
