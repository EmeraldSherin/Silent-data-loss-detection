import React, { useEffect, useState } from 'react';
import {
  Sparkles,
  ShieldCheck,
  AlertTriangle,
  CheckCircle2,
  ListChecks,
  Sliders,
  FileSearch,
  Activity,
  ArrowRight,
  Shield,
  HelpCircle,
  ExternalLink,
} from 'lucide-react';
import api from '../api';
import KPICard from '../components/KPICard';
import StatusBadge from '../components/StatusBadge';
import LoadingState from '../components/LoadingState';
import ErrorBanner from '../components/ErrorBanner';
import EmptyState from '../components/EmptyState';

export default function AIExplanationsPrevention({ selectedDataset = 'canonical_hospital_directory', selectedRunId, runs, onSelectRun }) {
  const [explanation, setExplanation] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);

  const fetchExplanation = async (runId, datasetName = selectedDataset) => {
    setLoading(true);
    setError(null);
    try {
      const data = runId ? await api.runExplanation(runId) : await api.explanations(datasetName);
      setExplanation(data);
    } catch (err) {
      if (err.message && err.message.includes('No pipeline runs available')) {
        setExplanation(null);
        setError(null);
      } else {
        setError(err.message);
      }
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    fetchExplanation(selectedRunId, selectedDataset);
  }, [selectedRunId, selectedDataset]);

  if (loading) return <LoadingState message="Synthesizing plain-language incident explanation and prevention playbook..." />;
  if (error) return <ErrorBanner error={error} onRetry={() => fetchExplanation(selectedRunId, selectedDataset)} />;
  if (!explanation) return <EmptyState title="No Explanation Available" message={`No pipeline runs recorded yet for dataset '${selectedDataset}'.`} />;

  const cited = explanation.cited_metrics || {};

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 24 }}>
      {/* Page Header */}
      <div className="page-header">
        <div>
          <h1 className="page-title">AI Explanations & Failure Prevention</h1>
          <p className="page-subtitle">
            Plain-language incident synthesis, verifiable metric citations, downstream operational warnings, and automated architectural prevention controls.
          </p>
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          <span style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>Explaining Run:</span>
          <select
            value={selectedRunId || ''}
            onChange={(e) => onSelectRun && onSelectRun(e.target.value)}
            style={{
              padding: '6px 12px',
              borderRadius: 6,
              border: '1px solid var(--border-light)',
              fontSize: '0.8rem',
              backgroundColor: '#ffffff',
              fontWeight: 600,
            }}
          >
            {runs.map((r) => (
              <option key={r.run_id} value={r.run_id}>
                {r.run_id.slice(0, 24)} ({r.loss_rate_pct}% loss)
              </option>
            ))}
          </select>
        </div>
      </div>

      {/* Provider Transparency Banner */}
      <div className="card" style={{ backgroundColor: 'var(--primary-light)', borderColor: 'var(--primary-border)' }}>
        <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: 10 }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
            <Sparkles size={20} color="var(--primary)" />
            <div>
              <span style={{ fontWeight: 700, fontSize: '0.92rem', color: 'var(--primary)' }}>
                Active Explanation Engine: <code>{explanation.provider_mode}</code>
              </span>
              <p style={{ fontSize: '0.78rem', color: 'var(--text-secondary)', marginTop: 2 }}>
                {explanation.provider_mode === 'DETERMINISTIC_RULES'
                  ? 'Verifiable deterministic rule-based synthesis generated directly from cryptographic ledger snapshots.'
                  : 'Synthesized using external LLM provider configured via backend credentials.'}
              </p>
            </div>
          </div>
          <span className="badge badge-info" style={{ fontWeight: 600 }}>
            Confidence: {explanation.confidence_level}
          </span>
        </div>
      </div>

      {/* Executive Summary & Condition */}
      <div className="card" style={{ borderLeft: '4px solid var(--primary)' }}>
        <div className="card-header">
          <div className="card-title">
            <ShieldCheck size={18} color="var(--primary)" />
            Executive Incident Synthesis
          </div>
          <span style={{ fontSize: '0.78rem', color: 'var(--text-muted)' }}>
            Run Target: <code>{explanation.run_id}</code>
          </span>
        </div>

        <div style={{ fontSize: '0.98rem', fontWeight: 600, color: 'var(--text-primary)', marginBottom: 12, lineHeight: 1.5 }}>
          {explanation.pipeline_condition}
        </div>

        <p style={{ fontSize: '0.9rem', color: 'var(--text-secondary)', lineHeight: 1.6, marginBottom: 16 }}>
          {explanation.executive_summary}
        </p>

        {/* Cited Metrics Badges */}
        <div style={{ paddingTop: 14, borderTop: '1px solid var(--border-light)' }}>
          <div style={{ fontSize: '0.78rem', fontWeight: 700, color: 'var(--text-muted)', textTransform: 'uppercase', marginBottom: 8 }}>
            Verified Metric Citations (Direct from Lakehouse Ledger):
          </div>
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: 10 }}>
            <span style={{ padding: '4px 10px', background: 'var(--bg-muted)', borderRadius: 6, fontSize: '0.8rem' }}>
              Expected: <strong>{cited.expected_records?.toLocaleString()}</strong>
            </span>
            <span style={{ padding: '4px 10px', background: 'var(--bg-muted)', borderRadius: 6, fontSize: '0.8rem' }}>
              Persisted: <strong>{cited.persisted_records?.toLocaleString()}</strong>
            </span>
            <span style={{ padding: '4px 10px', background: 'var(--bg-muted)', borderRadius: 6, fontSize: '0.8rem' }}>
              Missing: <strong style={{ color: cited.missing_records > 0 ? 'var(--danger)' : 'inherit' }}>{cited.missing_records?.toLocaleString()}</strong>
            </span>
            <span style={{ padding: '4px 10px', background: 'var(--bg-muted)', borderRadius: 6, fontSize: '0.8rem' }}>
              Quarantined: <strong>{cited.quarantined_records?.toLocaleString()}</strong>
            </span>
            <span style={{ padding: '4px 10px', background: 'var(--bg-muted)', borderRadius: 6, fontSize: '0.8rem' }}>
              Loss Rate: <strong style={{ color: cited.loss_rate_pct > 0 ? 'var(--danger)' : 'inherit' }}>{cited.loss_rate_pct}%</strong>
            </span>
            <span style={{ padding: '4px 10px', background: 'var(--bg-muted)', borderRadius: 6, fontSize: '0.8rem' }}>
              DQI: <strong>{cited.data_quality_index}/100</strong>
            </span>
            <span style={{ padding: '4px 10px', background: 'var(--bg-muted)', borderRadius: 6, fontSize: '0.8rem' }}>
              Status: <code>{cited.execution_status}</code>
            </span>
          </div>
        </div>
      </div>

      {/* Two Column Section: Detected Anomalies + Impact / Forecast Summaries */}
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(380px, 1fr))', gap: 20 }}>
        {/* Detected Anomalies Card */}
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <AlertTriangle size={18} color="var(--warning)" />
              Detected Failure Signatures
            </div>
          </div>
          <ul style={{ paddingLeft: 18, display: 'flex', flexDirection: 'column', gap: 10, fontSize: '0.88rem', color: 'var(--text-secondary)' }}>
            {(explanation.detected_anomalies || []).map((anom, idx) => (
              <li key={idx} style={{ lineHeight: 1.5 }}>{anom}</li>
            ))}
          </ul>
        </div>

        {/* Impact & Threshold Forecast Context */}
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Activity size={18} color="var(--primary)" />
              Downstream & Reliability Context
            </div>
          </div>
          <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
            <div style={{ padding: 12, background: 'var(--bg-muted)', borderRadius: 8 }}>
              <strong style={{ fontSize: '0.82rem', color: 'var(--text-primary)', display: 'block', marginBottom: 4 }}>
                Downstream Agency Impact:
              </strong>
              <div style={{ fontSize: '0.84rem', color: 'var(--text-secondary)', lineHeight: 1.5 }}>
                {explanation.downstream_impact_summary}
              </div>
            </div>

            <div style={{ padding: 12, background: 'var(--bg-muted)', borderRadius: 8 }}>
              <strong style={{ fontSize: '0.82rem', color: 'var(--text-primary)', display: 'block', marginBottom: 4 }}>
                Time-to-Threshold Horizon:
              </strong>
              <div style={{ fontSize: '0.84rem', color: 'var(--text-secondary)', lineHeight: 1.5 }}>
                {explanation.time_to_threshold_summary}
              </div>
            </div>
          </div>
        </div>
      </div>

      {/* Immediate Corrective Actions Checklist */}
      <div className="card">
        <div className="card-header">
          <div>
            <div className="card-title">
              <ListChecks size={18} color="var(--primary)" />
              Immediate Incident Response Playbook
            </div>
            <div className="card-subtitle">Prioritized actions for operational remediation</div>
          </div>
        </div>

        <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
          {(explanation.immediate_actions || []).map((action, idx) => (
            <div
              key={idx}
              style={{
                display: 'flex',
                alignItems: 'flex-start',
                gap: 12,
                padding: '12px 16px',
                border: '1px solid var(--border-light)',
                borderRadius: 8,
                backgroundColor: '#ffffff',
              }}
            >
              <span className={`badge ${action.priority.includes('CRITICAL') ? 'badge-danger' : 'badge-warning'}`} style={{ marginTop: 2 }}>
                {action.priority.replace(/_/g, ' ')}
              </span>
              <div style={{ flex: 1 }}>
                <div style={{ fontWeight: 600, fontSize: '0.88rem', color: 'var(--text-primary)' }}>
                  {action.action}
                </div>
                <div style={{ fontSize: '0.8rem', color: 'var(--text-muted)', marginTop: 2 }}>
                  <strong>Rationale:</strong> {action.rationale}
                </div>
              </div>
            </div>
          ))}
        </div>
      </div>

      {/* Automated Architectural Prevention Controls */}
      <div className="card">
        <div className="card-header">
          <div>
            <div className="card-title">
              <Shield size={18} color="var(--success)" />
              Automated Architectural Prevention Controls
            </div>
            <div className="card-subtitle">
              Engineered checkpoints to intercept silent failures before reaching downstream consumers
            </div>
          </div>
        </div>

        <div className="table-responsive">
          <table className="gov-table">
            <thead>
              <tr>
                <th>Rule ID</th>
                <th>Stage</th>
                <th>Rule Type</th>
                <th>Definition & Logic</th>
                <th>Action on Failure</th>
                <th>Architectural Rationale</th>
              </tr>
            </thead>
            <tbody>
              {(explanation.preventive_controls || []).map((rule, idx) => (
                <tr key={idx}>
                  <td><code>{rule.rule_id}</code></td>
                  <td><span className="badge badge-info">{rule.stage}</span></td>
                  <td><strong>{rule.rule_type}</strong></td>
                  <td style={{ fontSize: '0.82rem' }}>{rule.definition}</td>
                  <td><span className="badge badge-warning">{rule.action_on_failure}</span></td>
                  <td style={{ fontSize: '0.8rem', color: 'var(--text-secondary)' }}>{rule.rationale}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
