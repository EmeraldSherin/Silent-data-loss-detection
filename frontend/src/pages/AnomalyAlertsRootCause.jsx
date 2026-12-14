import React, { useEffect, useState } from 'react';
import {
  AlertOctagon,
  ShieldAlert,
  Search,
  Filter,
  Activity,
  Layers,
  ArrowRight,
  HelpCircle,
  FileText,
  AlertTriangle,
} from 'lucide-react';
import api from '../api';
import StatusBadge from '../components/StatusBadge';
import LoadingState from '../components/LoadingState';
import ErrorBanner from '../components/ErrorBanner';
import EmptyState from '../components/EmptyState';
import NinePointDiagnosisPanel from '../components/NinePointDiagnosisPanel';
import KPICard from '../components/KPICard';

export default function AnomalyAlertsRootCause({ selectedDataset = 'canonical_hospital_directory', selectedRunId, onSelectRun }) {
  const [anomalies, setAnomalies] = useState([]);
  const [selectedAnomaly, setSelectedAnomaly] = useState(null);
  const [severityInfo, setSeverityInfo] = useState(null);
  const [quarantined, setQuarantined] = useState([]);
  const [filterSeverity, setFilterSeverity] = useState('ALL');
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);

  const fetchData = async () => {
    setLoading(true);
    setError(null);
    try {
      const [anomData, sevData] = await Promise.all([
        api.anomalies({ datasetName: selectedDataset }),
        api.severity(selectedDataset),
      ]);
      setAnomalies(anomData);
      setSeverityInfo(sevData);

      if (anomData.length > 0) {
        // Select matching run or first anomaly
        const match = selectedRunId
          ? anomData.find((a) => a.run_id === selectedRunId)
          : anomData[0];
        setSelectedAnomaly(match || anomData[0]);
      } else {
        setSelectedAnomaly(null);
      }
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
    if (selectedAnomaly) {
      api.quarantine(selectedAnomaly.run_id)
        .then(setQuarantined)
        .catch(() => setQuarantined([]));
    }
  }, [selectedAnomaly]);

  const filtered = filterSeverity === 'ALL'
    ? anomalies
    : anomalies.filter((a) => a.severity === filterSeverity);

  if (loading) return <LoadingState message="Loading anomaly alerts and diagnostic evidence..." />;
  if (error) return <ErrorBanner error={error} onRetry={fetchData} />;

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 24 }}>
      {/* Page Header */}
      <div className="page-header">
        <div>
          <h1 className="page-title">Anomaly Alerts & Root Cause Analysis</h1>
          <p className="page-subtitle">
            Automated detection of silent pipeline dropouts, schema mismatches, and deterministic evidence-based root cause rankings.
          </p>
        </div>
        <div style={{ display: 'flex', gap: 10 }}>
          <button onClick={fetchData} className="btn-secondary">
            Refresh Alerts
          </button>
        </div>
      </div>

      {/* Multi-Run Severity Progression Metrics */}
      {severityInfo && (
        <div className="kpi-grid">
          <KPICard
            label="Current Severity Tier"
            value={severityInfo.current_severity || 'NORMAL'}
            icon={ShieldAlert}
            color={severityInfo.current_severity === 'CRITICAL' ? 'danger' : (severityInfo.current_severity === 'HIGH' ? 'warning' : 'info')}
            badge={<StatusBadge status={severityInfo.current_severity} />}
            subtext="Classified by loss velocity and DQI"
          />
          <KPICard
            label="Progression Pattern"
            value={severityInfo.progression || 'STEADY'}
            icon={Activity}
            color="primary"
            subtext={`Evaluated across ${severityInfo.runs_evaluated_count || 0} historical runs`}
          />
          <KPICard
            label="Loss Velocity"
            value={`${severityInfo.loss_velocity > 0 ? '+' : ''}${severityInfo.loss_velocity?.toFixed(2)}% / run`}
            icon={AlertTriangle}
            color={severityInfo.loss_velocity > 0 ? 'danger' : 'success'}
            subtext={`Acceleration: ${severityInfo.loss_acceleration > 0 ? '+' : ''}${severityInfo.loss_acceleration?.toFixed(2)}`}
          />
          <KPICard
            label="Trend Dynamics"
            value={severityInfo.is_escalating ? 'ESCALATING' : (severityInfo.is_persistent ? 'PERSISTENT' : 'STABLE')}
            icon={Layers}
            color={severityInfo.is_escalating ? 'danger' : 'primary'}
            subtext={severityInfo.rationale || 'Multi-run degradation behavior'}
          />
        </div>
      )}

      {/* Main Grid: Alert Table (Left) + 9-Point Diagnostic Panel (Right) */}
      <div style={{ display: 'grid', gridTemplateColumns: 'minmax(380px, 1fr) minmax(460px, 1.3fr)', gap: 24, alignItems: 'start' }}>
        {/* Left Column: Filter & Alerts Table */}
        <div style={{ display: 'flex', flexDirection: 'column', gap: 16 }}>
          {/* Severity Filter Bar */}
          <div className="filter-bar">
            <span style={{ fontSize: '0.8rem', fontWeight: 600, color: 'var(--text-muted)', display: 'flex', alignItems: 'center', gap: 4 }}>
              <Filter size={14} /> Filter:
            </span>
            {['ALL', 'CRITICAL', 'HIGH', 'MEDIUM', 'LOW'].map((sev) => (
              <button
                key={sev}
                className={`filter-btn ${filterSeverity === sev ? 'active' : ''}`}
                onClick={() => setFilterSeverity(sev)}
              >
                {sev}
              </button>
            ))}
            <span style={{ marginLeft: 'auto', fontSize: '0.78rem', color: 'var(--text-muted)' }}>
              Showing {filtered.length} of {anomalies.length}
            </span>
          </div>

          {/* Alerts List Card */}
          <div className="card" style={{ padding: 0 }}>
            <div style={{ padding: '16px 20px', borderBottom: '1px solid var(--border-light)' }}>
              <h3 style={{ fontSize: '0.95rem', fontWeight: 600, color: 'var(--text-primary)' }}>
                Detected Pipeline Failure Incidents
              </h3>
              <p style={{ fontSize: '0.78rem', color: 'var(--text-muted)' }}>
                Select an alert to view its 9-point diagnosis panel and supporting evidence
              </p>
            </div>

            {filtered.length === 0 ? (
              <div style={{ padding: 32 }}>
                <EmptyState title="No Alerts in Selected Tier" message="Zero anomalies matching this filter criteria." />
              </div>
            ) : (
              <div style={{ maxHeight: 680, overflowY: 'auto' }}>
                {filtered.map((item) => {
                  const isSelected = selectedAnomaly && selectedAnomaly.anomaly_id === item.anomaly_id;
                  return (
                    <div
                      key={item.anomaly_id}
                      onClick={() => {
                        setSelectedAnomaly(item);
                        if (onSelectRun) onSelectRun(item.run_id);
                      }}
                      style={{
                        padding: '14px 18px',
                        borderBottom: '1px solid var(--border-light)',
                        backgroundColor: isSelected ? 'var(--primary-light)' : '#ffffff',
                        borderLeft: isSelected ? '4px solid var(--primary)' : '4px solid transparent',
                        cursor: 'pointer',
                        transition: 'background-color 0.1s',
                      }}
                    >
                      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 6 }}>
                        <StatusBadge status={item.severity} />
                        <span style={{ fontSize: '0.72rem', color: 'var(--text-muted)' }}>
                          {item.timestamp?.slice(0, 19).replace('T', ' ')}
                        </span>
                      </div>
                      <div style={{ fontWeight: 600, fontSize: '0.88rem', color: 'var(--text-primary)', marginBottom: 4 }}>
                        {item.title}
                      </div>
                      <div style={{ display: 'flex', justifyContent: 'space-between', fontSize: '0.78rem', color: 'var(--text-secondary)' }}>
                        <span>Run: <code>{item.run_id.slice(0, 18)}...</code></span>
                        <span>Loss: <strong style={{ color: item.loss_rate_pct > 0 ? 'var(--danger)' : 'inherit' }}>{item.loss_rate_pct}%</strong></span>
                        <span>Missing: {item.missing_records?.toLocaleString()}</span>
                      </div>
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        </div>

        {/* Right Column: 9-Point Diagnostic Panel */}
        <div style={{ display: 'flex', flexDirection: 'column', gap: 20 }}>
          {selectedAnomaly ? (
            <>
              <NinePointDiagnosisPanel anomaly={selectedAnomaly} />

              {/* Quarantined Records Table for Selected Anomaly */}
              <div className="card">
                <div className="card-header">
                  <div>
                    <div className="card-title">
                      <FileText size={18} color="var(--primary)" />
                      Quarantined Records Diagnostics
                    </div>
                    <div className="card-subtitle">
                      Validation error entries for run <code>{selectedAnomaly.run_id}</code>
                    </div>
                  </div>
                  <span style={{ fontSize: '0.78rem', fontWeight: 600, color: 'var(--text-muted)' }}>
                    {quarantined.length} records quarantined
                  </span>
                </div>

                {quarantined.length === 0 ? (
                  <div style={{ padding: '16px 0', color: 'var(--text-muted)', fontSize: '0.85rem' }}>
                    Zero quarantined records found for this run (indicates silent dropout rather than validation rejection).
                  </div>
                ) : (
                  <div className="table-responsive" style={{ maxHeight: 250, overflowY: 'auto' }}>
                    <table className="gov-table">
                      <thead>
                        <tr>
                          <th>Record ID</th>
                          <th>Error Type</th>
                          <th>Error Message</th>
                          <th>Stage</th>
                        </tr>
                      </thead>
                      <tbody>
                        {quarantined.slice(0, 10).map((q, idx) => (
                          <tr key={idx}>
                            <td><code>{q.record_identifier || q.record_id || `rec_${idx}`}</code></td>
                            <td><span className="badge badge-warning">{q.error_type}</span></td>
                            <td style={{ fontSize: '0.8rem', color: 'var(--text-secondary)' }}>{q.error_message}</td>
                            <td><span style={{ fontSize: '0.75rem', fontWeight: 600 }}>{q.stage}</span></td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>
            </>
          ) : (
            <EmptyState title="No Alert Selected" message="Choose an anomaly from the left ledger to inspect its diagnostic breakdown." />
          )}
        </div>
      </div>
    </div>
  );
}
