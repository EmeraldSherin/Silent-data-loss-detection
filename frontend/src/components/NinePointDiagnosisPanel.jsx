import React from 'react';
import {
  AlertCircle,
  CheckCircle2,
  TrendingDown,
  FileSearch,
  ListOrdered,
  HelpCircle,
  EyeOff,
  Wrench,
  ShieldAlert,
} from 'lucide-react';
import StatusBadge from './StatusBadge';

export default function NinePointDiagnosisPanel({ anomaly, onClose }) {
  if (!anomaly) return null;

  const diag = anomaly.diagnosis || {};

  return (
    <div className="card" style={{ borderLeft: '4px solid var(--primary)', backgroundColor: '#ffffff' }}>
      <div className="card-header" style={{ paddingBottom: 12, borderBottom: '1px solid var(--border-light)' }}>
        <div>
          <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
            <span style={{ fontSize: '0.75rem', fontWeight: 700, color: 'var(--text-muted)' }}>
              {anomaly.anomaly_id}
            </span>
            <StatusBadge status={anomaly.severity} />
            <span style={{ fontSize: '0.75rem', color: 'var(--text-muted)' }}>
              Run: <code>{anomaly.run_id}</code>
            </span>
          </div>
          <h2 style={{ fontSize: '1.15rem', fontWeight: 700, color: 'var(--text-primary)', marginTop: 4 }}>
            {anomaly.title}
          </h2>
        </div>
        {onClose && (
          <button onClick={onClose} className="btn-secondary" style={{ padding: '4px 10px', fontSize: '0.78rem' }}>
            Close Panel
          </button>
        )}
      </div>

      <div className="nine-point-panel" style={{ marginTop: 16 }}>
        {/* 1. What was detected */}
        <div className="diagnosis-step" style={{ borderLeftColor: 'var(--danger)' }}>
          <div className="diagnosis-step-title">
            <AlertCircle size={15} color="var(--danger)" />
            1. What Was Detected
          </div>
          <div className="diagnosis-step-content" style={{ fontWeight: 600, color: 'var(--danger-text)' }}>
            {diag.detected || 'Unreconciled record count discrepancy observed.'}
          </div>
        </div>

        {/* 2. Expected behaviour or baseline */}
        <div className="diagnosis-step" style={{ borderLeftColor: 'var(--success)' }}>
          <div className="diagnosis-step-title">
            <CheckCircle2 size={15} color="var(--success)" />
            2. Expected Baseline Behaviour
          </div>
          <div className="diagnosis-step-content">
            {diag.expected_baseline || '100% stage continuity with zero silent loss.'}
          </div>
        </div>

        {/* 3. Actual observed behaviour */}
        <div className="diagnosis-step" style={{ borderLeftColor: 'var(--warning)' }}>
          <div className="diagnosis-step-title">
            <TrendingDown size={15} color="var(--warning)" />
            3. Actual Observed Behaviour
          </div>
          <div className="diagnosis-step-content">
            {diag.actual_observed || `Observed ${anomaly.observed_records} persisted vs ${anomaly.expected_records} expected.`}
          </div>
        </div>

        {/* 4. Quantified deviation */}
        <div className="diagnosis-step" style={{ borderLeftColor: 'var(--info)' }}>
          <div className="diagnosis-step-title">
            <TrendingDown size={15} color="var(--info)" />
            4. Quantified Deviation
          </div>
          <div className="diagnosis-step-content">
            <div style={{ display: 'flex', gap: 16, flexWrap: 'wrap', marginTop: 4 }}>
              <div><strong>Loss Rate:</strong> <span style={{ color: 'var(--danger)' }}>{anomaly.loss_rate_pct}%</span></div>
              <div><strong>Missing:</strong> {anomaly.missing_records?.toLocaleString()} records</div>
              <div><strong>Quarantined:</strong> {anomaly.quarantined_records?.toLocaleString()} records</div>
              <div><strong>Observed DQI:</strong> {anomaly.dqi}/100</div>
            </div>
          </div>
        </div>

        {/* 5. Supporting evidence */}
        <div className="diagnosis-step" style={{ borderLeftColor: 'var(--primary)' }}>
          <div className="diagnosis-step-title">
            <FileSearch size={15} color="var(--primary)" />
            5. Supporting Evidence Collected
          </div>
          <div className="diagnosis-step-content">
            <ul style={{ paddingLeft: 18, marginTop: 4, display: 'flex', flexDirection: 'column', gap: 4 }}>
              {(diag.supporting_evidence || []).map((ev, idx) => (
                <li key={idx}>{ev}</li>
              ))}
            </ul>
          </div>
        </div>

        {/* 6. Ranked possible causes */}
        <div className="diagnosis-step" style={{ borderLeftColor: '#8b5cf6' }}>
          <div className="diagnosis-step-title">
            <ListOrdered size={15} color="#8b5cf6" />
            6. Ranked Possible Root Causes
          </div>
          <div className="diagnosis-step-content">
            <div style={{ display: 'flex', flexDirection: 'column', gap: 8, marginTop: 6 }}>
              {(diag.ranked_causes || []).map((cause, idx) => (
                <div key={idx} style={{ padding: '8px 12px', background: '#ffffff', border: '1px solid var(--border-light)', borderRadius: 6 }}>
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                    <span style={{ fontWeight: 600, color: 'var(--text-primary)' }}>
                      #{cause.rank || idx + 1}: <code>{cause.cause_code}</code>
                    </span>
                    <span style={{ fontSize: '0.72rem', padding: '2px 6px', background: 'var(--bg-muted)', borderRadius: 4, fontWeight: 600 }}>
                      Stage: {cause.stage_origin} | Confidence: {cause.confidence}
                    </span>
                  </div>
                  <div style={{ fontSize: '0.8rem', color: 'var(--text-secondary)', marginTop: 4 }}>
                    {cause.description}
                  </div>
                </div>
              ))}
            </div>
          </div>
        </div>

        {/* 7. Why each cause is plausible */}
        <div className="diagnosis-step" style={{ borderLeftColor: 'var(--text-secondary)' }}>
          <div className="diagnosis-step-title">
            <HelpCircle size={15} color="var(--text-secondary)" />
            7. Plausibility Reasoning
          </div>
          <div className="diagnosis-step-content">
            {diag.plausibility_reasoning}
          </div>
        </div>

        {/* 8. What evidence is missing */}
        <div className="diagnosis-step" style={{ borderLeftColor: '#eab308' }}>
          <div className="diagnosis-step-title">
            <EyeOff size={15} color="#eab308" />
            8. What Evidence Is Missing (Residual Uncertainty)
          </div>
          <div className="diagnosis-step-content">
            <ul style={{ paddingLeft: 18, marginTop: 4, display: 'flex', flexDirection: 'column', gap: 4 }}>
              {(diag.missing_evidence || []).map((m, idx) => (
                <li key={idx} style={{ color: 'var(--text-muted)' }}>{m}</li>
              ))}
            </ul>
          </div>
        </div>

        {/* 9. Recommended investigation steps */}
        <div className="diagnosis-step" style={{ borderLeftColor: 'var(--success)' }}>
          <div className="diagnosis-step-title">
            <Wrench size={15} color="var(--success)" />
            9. Recommended Investigation & Remediation Steps
          </div>
          <div className="diagnosis-step-content">
            <ol style={{ paddingLeft: 18, marginTop: 4, display: 'flex', flexDirection: 'column', gap: 6 }}>
              {(diag.recommended_investigation_steps || []).map((step, idx) => (
                <li key={idx} style={{ fontWeight: 500 }}>{step}</li>
              ))}
            </ol>
          </div>
        </div>
      </div>
    </div>
  );
}
