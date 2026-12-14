import React, { useEffect, useState } from 'react';
import {
  GitFork,
  Building2,
  AlertOctagon,
  ShieldAlert,
  ArrowRight,
  Database,
  Crosshair,
  Layers,
  CheckCircle,
  FileText,
  Search,
} from 'lucide-react';
import api from '../api';
import KPICard from '../components/KPICard';
import StatusBadge from '../components/StatusBadge';
import LoadingState from '../components/LoadingState';
import ErrorBanner from '../components/ErrorBanner';
import EmptyState from '../components/EmptyState';

export default function DownstreamImpactAnalysis({ selectedDataset = 'canonical_hospital_directory', selectedRunId, runs, onSelectRun }) {
  const [impact, setImpact] = useState(null);
  const [graphData, setGraphData] = useState(null);
  const [selectedAttr, setSelectedAttr] = useState('coordinates');
  const [traceData, setTraceData] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);

  const canonicalAttributes = graphData?.canonical_fields?.length
    ? graphData.canonical_fields
    : ['coordinates', 'emergency_service', 'beds', 'doctors', 'district', 'category', 'care_type', 'entity_name', 'pincode'];

  const fetchImpactAndGraph = async (runId, datasetName = selectedDataset) => {
    setLoading(true);
    setError(null);
    try {
      const gData = await api.lineageGraph(datasetName);
      setGraphData(gData);

      const fields = gData?.canonical_fields || [];
      if (fields.length > 0 && !fields.includes(selectedAttr)) {
        setSelectedAttr(fields.includes('coordinates') ? 'coordinates' : fields[0]);
      }

      if (runId) {
        const impData = await api.lineageImpact(runId);
        setImpact(impData);
      } else {
        setImpact(null);
      }
    } catch (err) {
      setError(err.message);
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    const activeRun = selectedRunId || (runs && runs.length > 0 ? runs[0].run_id : null);
    fetchImpactAndGraph(activeRun, selectedDataset);
  }, [selectedRunId, selectedDataset, runs]);

  useEffect(() => {
    if (selectedAttr && graphData?.canonical_fields?.includes(selectedAttr)) {
      api.traceAttribute(selectedAttr, selectedDataset)
        .then(setTraceData)
        .catch(() => setTraceData(null));
    } else if (selectedAttr && !graphData) {
      api.traceAttribute(selectedAttr, selectedDataset)
        .then(setTraceData)
        .catch(() => setTraceData(null));
    }
  }, [selectedAttr, selectedDataset, graphData]);

  if (loading) return <LoadingState message="Loading dataset lineage DAG and downstream impact assessment..." />;
  if (error) return <ErrorBanner error={error} onRetry={() => fetchImpactAndGraph(selectedRunId, selectedDataset)} />;
  if (!graphData && !impact) return <EmptyState title="No Lineage Impact Telemetry" message="Select a dataset and valid run to evaluate downstream impact." />;

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 24 }}>
      {/* Page Header */}
      <div className="page-header">
        <div>
          <h1 className="page-title">Data Lineage & Downstream Impact Analysis</h1>
          <p className="page-subtitle">
            Dataset: <code>{graphData?.dataset_name || selectedDataset}</code> &nbsp;|&nbsp; Source: <code>{graphData?.source_file || 'N/A'}</code> &nbsp;|&nbsp; Nodes: {graphData?.total_nodes ?? 0} &nbsp;|&nbsp; Edges: {graphData?.total_edges ?? 0}
          </p>
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          <span style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>Analyzing Run:</span>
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
            {runs.length === 0 && <option disabled value="">No runs recorded for this dataset</option>}
          </select>
        </div>
      </div>

      {/* Blast Radius Summary KPIs */}
      {impact ? (
      <>
      <div className="kpi-grid">
        <KPICard
          label="Overall Blast Radius"
          value={`${impact.overall_blast_radius_pct?.toFixed(1)}%`}
          icon={Crosshair}
          color={impact.overall_blast_radius_pct > 50 ? 'danger' : (impact.overall_blast_radius_pct > 0 ? 'warning' : 'success')}
          subtext={`${impact.impacted_consumer_count} of ${impact.total_consumer_count} configured consumers (${impact.consumer_configuration_status || 'CONFIGURED'})`}
        />
        <KPICard
          label="Highest Modeled Impact"
          value={impact.highest_impact_level}
          icon={ShieldAlert}
          color={impact.highest_impact_level === 'CRITICAL' ? 'danger' : (impact.highest_impact_level === 'HIGH' ? 'warning' : 'info')}
          badge={<StatusBadge status={impact.highest_impact_level} />}
          subtext="Modeled downstream impact (external unverified)"
        />
        <KPICard
          label="Compromised Attributes"
          value={impact.compromised_attributes?.length || 0}
          icon={Layers}
          color="info"
          subtext={impact.compromised_attributes?.length > 0 ? impact.compromised_attributes.join(', ') : 'None detected'}
        />
        <KPICard
          label="Unpersisted / Quarantined"
          value={`${impact.unexplained_missing_records_count ?? impact.dropped_records_count ?? 0} / ${impact.quarantined_records_count ?? 0}`}
          icon={Building2}
          color="primary"
          subtext={`Duplicates: ${impact.duplicate_records_count ?? 0} | Districts: ${impact.affected_districts?.length || 0}`}
        />
      </div>

      {/* Agency-by-Agency Impact Breakdown */}
      <div className="card">
        <div className="card-header">
          <div>
            <div className="card-title">
              <Building2 size={18} color="var(--primary)" />
              Configured Downstream Consumers Assessment
            </div>
            <div className="card-subtitle">
              Dataset-scoped dependency assessment for run <code>{selectedRunId}</code> ({impact.external_impact_disclaimer || 'External consumer impact not independently verified'})
            </div>
          </div>
          <span className="badge badge-info">{impact.consumer_configuration_status || 'CONFIGURED'}</span>
        </div>

        {(!impact.consumer_impacts || impact.consumer_impacts.length === 0) ? (
          <EmptyState
            title="Downstream Consumers Unconfigured"
            message={`No downstream consumers are configured for dataset '${impact.dataset_name || selectedDataset}'. Hospital consumers are intentionally isolated from unrelated datasets.`}
          />
        ) : (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 16 }}>
          {(impact.consumer_impacts || []).map((consumer) => {
            const isCrit = consumer.criticality === 'CRITICAL';
            const isImpCritical = consumer.impact_level === 'CRITICAL';
            const isImpHigh = consumer.impact_level === 'HIGH';

            let borderColor = 'var(--border-light)';
            if (isImpCritical) borderColor = 'var(--danger)';
            else if (isImpHigh) borderColor = 'var(--warning)';

            return (
              <div
                key={consumer.consumer_id}
                style={{
                  border: `1px solid ${borderColor}`,
                  borderLeft: `5px solid ${isImpCritical ? 'var(--danger)' : (isImpHigh ? 'var(--warning)' : 'var(--primary)')}`,
                  borderRadius: 'var(--radius-sm)',
                  padding: '16px 20px',
                  backgroundColor: '#ffffff',
                }}
              >
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 8, flexWrap: 'wrap', gap: 8 }}>
                  <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
                    <span style={{ fontSize: '1.05rem', fontWeight: 700, color: 'var(--text-primary)' }}>
                      🏢 {consumer.consumer_name}
                    </span>
                    <span style={{ fontSize: '0.72rem', color: 'var(--text-muted)' }}>
                      ({consumer.consumer_id})
                    </span>
                  </div>
                  <div style={{ display: 'flex', gap: 8 }}>
                    <StatusBadge status={consumer.criticality} label={`Tier: ${consumer.criticality}`} />
                    <StatusBadge status={consumer.impact_level} label={`Impact: ${consumer.impact_level} (${consumer.impact_score?.toFixed(1)}%)`} />
                  </div>
                </div>

                <div style={{ fontSize: '0.8rem', color: 'var(--text-muted)', marginBottom: 8 }}>
                  <strong>Governing Agency:</strong> {consumer.agency} &nbsp;|&nbsp;
                  <strong>Required Fields Compromised:</strong>{' '}
                  <code style={{ color: consumer.affected_required_fields?.length > 0 ? 'var(--danger)' : 'var(--success-text)', fontWeight: 600 }}>
                    {consumer.affected_required_fields?.length > 0 ? consumer.affected_required_fields.join(', ') : 'None (Intact)'}
                  </code>
                </div>

                <div style={{ fontSize: '0.88rem', color: 'var(--text-secondary)', lineHeight: 1.5, marginBottom: 12 }}>
                  <strong>Operational Consequence:</strong> {consumer.operational_consequence}
                </div>

                <div
                  style={{
                    backgroundColor: isImpCritical ? 'var(--danger-light)' : (isImpHigh ? 'var(--warning-light)' : 'var(--bg-muted)'),
                    border: `1px solid ${isImpCritical ? 'var(--danger-border)' : (isImpHigh ? 'var(--warning-border)' : 'var(--border-light)')}`,
                    padding: '10px 14px',
                    borderRadius: 6,
                    fontSize: '0.82rem',
                    color: isImpCritical ? 'var(--danger-text)' : (isImpHigh ? 'var(--warning-text)' : 'var(--text-primary)'),
                  }}
                >
                  <strong style={{ display: 'block', marginBottom: 2 }}>🛡️ Automated Mitigation Protocol:</strong>
                  {consumer.mitigation_action}
                </div>
              </div>
            );
          })}
        </div>
        )}
      </div>
      </>
      ) : (
        <div className="card">
          <EmptyState
            title="No Run Selected for This Dataset"
            message={`Showing isolated lineage graph for '${selectedDataset}'. Execute or select a run to view confirmed blast-radius metrics.`}
          />
        </div>
      )}

      {/* Interactive Canonical Attribute Lineage Tracer */}
      <div className="card">
        <div className="card-header">
          <div>
            <div className="card-title">
              <GitFork size={18} color="var(--primary)" />
              Interactive Attribute Lineage Explorer
            </div>
            <div className="card-subtitle">
              Trace any canonical field in <code>{selectedDataset}</code> backwards to exact source CSV column(s) and forwards to dependent consumers
            </div>
          </div>
          <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
            <span style={{ fontSize: '0.8rem', fontWeight: 600, color: 'var(--text-secondary)' }}>Select Attribute:</span>
            <select
              value={selectedAttr}
              onChange={(e) => setSelectedAttr(e.target.value)}
              style={{
                padding: '6px 12px',
                borderRadius: 6,
                border: '1px solid var(--border-light)',
                fontSize: '0.8rem',
                backgroundColor: '#ffffff',
                fontWeight: 600,
              }}
            >
              {canonicalAttributes.map((attr) => (
                <option key={attr} value={attr}>{attr}</option>
              ))}
            </select>
          </div>
        </div>

        {traceData ? (
          <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(320px, 1fr))', gap: 20 }}>
            {/* Upstream Lineage */}
            <div style={{ padding: 18, background: 'var(--bg-muted)', borderRadius: 8, border: '1px solid var(--border-light)' }}>
              <h4 style={{ fontSize: '0.9rem', fontWeight: 700, color: 'var(--primary)', marginBottom: 12, display: 'flex', alignItems: 'center', gap: 6 }}>
                ⬅️ Upstream Extraction Lineage
              </h4>
              <div style={{ fontSize: '0.84rem', display: 'flex', flexDirection: 'column', gap: 8 }}>
                <div><strong>Canonical Field:</strong> <code>{traceData.canonical_field}</code></div>
                <div><strong>Source File Columns:</strong> <code>{traceData.upstream_source_fields?.join(', ') || 'N/A'}</code></div>
                <div>
                  <strong>Pipeline Stages Traversed:</strong>
                  <ul style={{ paddingLeft: 18, marginTop: 4 }}>
                    {(traceData.upstream_pipeline_stages || []).map((s, idx) => (
                      <li key={idx}><code>{s}</code></li>
                    ))}
                  </ul>
                </div>
              </div>
            </div>

            {/* Downstream Consumers */}
            <div style={{ padding: 18, background: 'var(--bg-muted)', borderRadius: 8, border: '1px solid var(--border-light)' }}>
              <h4 style={{ fontSize: '0.9rem', fontWeight: 700, color: 'var(--primary)', marginBottom: 12, display: 'flex', alignItems: 'center', gap: 6 }}>
                ➡️ Downstream Dependent Consumers
              </h4>
              <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
                {(traceData.downstream_consumers || []).map((c, idx) => (
                  <div key={idx} style={{ padding: '8px 12px', background: '#ffffff', borderRadius: 6, border: '1px solid var(--border-light)', fontSize: '0.82rem' }}>
                    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                      <strong>{c.name}</strong>
                      <span className={`badge ${c.is_required ? 'badge-danger' : 'badge-healthy'}`} style={{ fontSize: '0.68rem' }}>
                        {c.is_required ? 'REQUIRED FIELD' : 'OPTIONAL FIELD'}
                      </span>
                    </div>
                    <div style={{ fontSize: '0.75rem', color: 'var(--text-muted)', marginTop: 2 }}>
                      Criticality: {c.criticality}
                    </div>
                  </div>
                ))}
              </div>
            </div>
          </div>
        ) : (
          <EmptyState title="Loading attribute lineage..." />
        )}
      </div>
    </div>
  );
}
