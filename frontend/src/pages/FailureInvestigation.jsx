import { useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { Bar, BarChart, CartesianGrid, Cell, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import api from '../api.js';
import { useAsync, fmtInt, fmtNum, fmtPct, fmtDateTime } from '../hooks.js';
import { useDataset } from '../datasetContext.js';
import { Async, Drawer, Facts, Kpi, Notice, PageHeader, Panel, Pill, Table } from '../components/ui.jsx';

const human = (k) => { const s = String(k ?? '').toLowerCase().replaceAll('_', ' '); return s.charAt(0).toUpperCase() + s.slice(1); };
const RANK = ['LOW', 'MEDIUM', 'HIGH', 'CRITICAL'];
const SEVERITIES = ['ALL', ...[...RANK].reverse()];
const primaryCause = (a) => a.diagnosis?.ranked_causes?.[0]?.cause_code;

export default function FailureInvestigation() {
  const { name, dataset } = useDataset();
  const [params, setParams] = useSearchParams();
  const list = useAsync(() => api.anomalies({ datasetName: name, limit: 200 }), `an-${name}`);
  const severity = useAsync(() => api.severity(name), `sev-${name}`);
  const open = (id) => setParams(id ? { incident: id } : {});
  return (
    <>
      <PageHeader title="Failure investigation" description={`Detected anomalies for ${dataset.display_name}. Select an incident for the full investigation.`} />
      <Async state={list}>
        {(data) => (Array.isArray(data) && data.length
          ? <Content name={name} items={data} sev={severity} selectedId={params.get('incident')} open={open} />
          : <Notice kind="empty" title="No anomalies detected for this dataset">Anomalies appear here when a run loses or quarantines records.</Notice>)}
      </Async>
    </>
  );
}

function Content({ name, items, sev, selectedId, open }) {
  const [filter, setFilter] = useState('ALL');
  const rows = filter === 'ALL' ? items : items.filter((i) => i.severity === filter);
  const selected = items.find((i) => i.anomaly_id === selectedId);
  const top = items.reduce((m, i) => (RANK.indexOf(i.severity) > RANK.indexOf(m) ? i.severity : m), 'LOW');
  const counts = RANK.map((s) => [s, items.filter((i) => i.severity === s).length]).filter(([, n]) => n).reverse().map(([s, n]) => `${n} ${s.toLowerCase()}`).join(', ');
  const s = sev.data;

  return (
    <>
      <div className="kpi-grid">
        <Kpi label="Detected anomalies" value={fmtInt(items.length)} hint={counts} />
        <Kpi label="Highest severity" value={<Pill value={top} />} />
        <Kpi label="Highest data loss" value={fmtPct(Math.max(...items.map((i) => i.loss_rate_pct ?? 0)))} />
        <Kpi label="Records unaccounted for" value={fmtInt(items.reduce((t, i) => t + (i.missing_records ?? 0), 0))} hint={`${fmtInt(items.reduce((t, i) => t + (i.quarantined_records ?? 0), 0))} quarantined`} />
        <Kpi label="Severity pattern" value={s ? human(s.pattern) : '—'} hint={s ? `${fmtInt(s.runs_evaluated_count)} runs evaluated` : sev.error ? 'Unavailable' : 'Loading…'} />
      </div>

      <Panel
        title="Detected anomalies" subtitle="Detection method is not reported by the backend, so it is not listed." flush
        actions={<select className="plain-select" aria-label="Filter by severity" value={filter} onChange={(e) => setFilter(e.target.value)}>{SEVERITIES.map((v) => <option key={v} value={v}>{v === 'ALL' ? 'All severities' : human(v)}</option>)}</select>}
      >
        <Table
          rows={rows} rowKey={(r) => r.anomaly_id} selectedKey={selectedId} onRowClick={(r) => open(r.anomaly_id)} empty="No anomalies match this severity."
          columns={[
            { key: 'title', label: 'Anomaly type' },
            { key: 'affected_entity', label: 'Dataset' },
            { key: 'run_id', label: 'Execution ID' },
            { key: 'severity', label: 'Severity', render: (r) => <Pill value={r.severity} /> },
            { key: 'status', label: 'Status', render: (r) => <Pill value={r.status} /> },
            { key: 'expected_records', label: 'Expected', align: 'right', render: (r) => fmtInt(r.expected_records) },
            { key: 'observed_records', label: 'Actual', align: 'right', render: (r) => fmtInt(r.observed_records) },
            { key: 'loss_rate_pct', label: 'Data loss', align: 'right', render: (r) => fmtPct(r.loss_rate_pct) },
            { key: 'timestamp', label: 'Detected', render: (r) => fmtDateTime(r.timestamp) },
          ]}
        />
      </Panel>

      <Panel title="Record loss across runs" subtitle="Loss rate for every run of this dataset. The selected incident's run is highlighted.">
        <Async state={sev}>
          {(d) => {
            const snaps = (d?.snapshots || []).map((x) => ({ run_id: x.run_id, t: new Date(x.timestamp).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' }), loss: x.loss_rate_pct }));
            return (
              <>
                <Facts items={[['Current severity', <Pill key="s" value={d.current_severity} />], ['Loss velocity', fmtNum(d.loss_velocity, 3)], ['Escalating', d.is_escalating ? 'Yes' : 'No'], ['Persistent', d.is_persistent ? 'Yes' : 'No']]} />
                {d.rationale && <p className="muted-text">{d.rationale}</p>}
                {snaps.length === 0 ? <Notice kind="na" title="No run history reported" /> : (
                  <div className="chart-box">
                    <ResponsiveContainer width="100%" height="100%">
                      <BarChart data={snaps} margin={{ top: 8, right: 8, bottom: 0, left: 0 }}>
                        <CartesianGrid stroke="#e3e8ef" vertical={false} />
                        <XAxis dataKey="t" tick={{ fontSize: 11 }} minTickGap={24} />
                        <YAxis tick={{ fontSize: 11 }} width={40} unit="%" />
                        <Tooltip formatter={(v) => `${v}%`} labelFormatter={(l, p) => p?.[0]?.payload?.run_id ?? l} />
                        <Bar dataKey="loss" name="Loss rate" radius={[3, 3, 0, 0]}>
                          {snaps.map((x) => <Cell key={x.run_id} fill={x.run_id === selected?.run_id ? '#2557d6' : '#b8c7ea'} />)}
                        </Bar>
                      </BarChart>
                    </ResponsiveContainer>
                  </div>
                )}
              </>
            );
          }}
        </Async>
      </Panel>

      <Drawer open={!!selected} onClose={() => open(null)} title={selected?.title} subtitle={selected ? `${selected.affected_entity}` : ''}>
        {selected && <Detail a={selected} items={items} name={name} />}
      </Drawer>
    </>
  );
}

function BulletList({ list }) {
  return list?.length ? <ul className="plain-list">{list.map((x) => <li key={x}>{x}</li>)}</ul> : <p className="muted-text">None reported.</p>;
}

function Detail({ a, items, name }) {
  const d = a.diagnosis || {};
  const ev = useAsync(() => api.anomalyEvidence(a.anomaly_id, name), `ev-${a.anomaly_id}`);
  const rc = useAsync(() => api.rootCause(a.run_id, name), `rc-${a.run_id}`);
  const others = items.filter((i) => i.anomaly_id !== a.anomaly_id);
  const same = others.filter((i) => primaryCause(i) && primaryCause(i) === primaryCause(a));
  const avg = others.length ? others.reduce((t, i) => t + (i.loss_rate_pct ?? 0), 0) / others.length : null;

  return (
    <>
      <div className="drawer-tags"><Pill value={a.severity} /><Pill value={a.status} /><span className="muted-text">Detected {fmtDateTime(a.timestamp)}</span></div>
      <section className="drawer-sec">
        <h3>Incident summary</h3>
        <Facts items={[['Dataset', a.affected_entity], ['Source system', a.source_system], ['Execution ID', a.run_id], ['Anomaly type', a.title], ['Detection method', 'Not provided by backend'], ['Expected records', fmtInt(a.expected_records)], ['Actual records', fmtInt(a.observed_records)], ['Missing records', fmtInt(a.missing_records)], ['Quarantined records', fmtInt(a.quarantined_records)], ['Data loss', fmtPct(a.loss_rate_pct)], ['Data quality index', fmtNum(a.dqi)], ['Reconciliation', a.reconciliation_discrepancy]]} />
        {d.detected && <p>{d.detected}</p>}
        {d.quantified_deviation && <p className="muted-text">{d.quantified_deviation}</p>}
      </section>

      <section className="drawer-sec">
        <h3>Root-cause ranking</h3>
        {(d.ranked_causes || []).length === 0 ? <Notice kind="na" title="No ranked causes reported" /> : (
          <ol className="causes">
            {d.ranked_causes.map((c) => (
              <li key={`${c.rank}-${c.cause_code}`}>
                <div className="cause-head"><span className="rank">{c.rank}</span><strong>{human(c.cause_code)}</strong><Pill value={c.confidence} /><Pill tone="neutral">{human(c.stage_origin)}</Pill></div>
                <p>{c.description}</p>
                {c.plausibility && <p className="muted-text">{c.plausibility}</p>}
              </li>
            ))}
          </ol>
        )}
        <h4>Diagnostic engine result</h4>
        <Async state={rc}>
          {(r) => (
            <>
              <Facts items={[['Primary cause', human(r.primary_cause)], ['Confidence', <Pill key="c" value={r.confidence} />], ['Silent failure', r.is_silent_failure ? 'Yes' : 'No'], ['Affected stages', (r.affected_stages || []).map(human).join(', ')]]} />
              {r.diagnostic_narrative && <p className="muted-text">{r.diagnostic_narrative}</p>}
              {r.contributing_factors?.length > 0 && <BulletList list={r.contributing_factors} />}
            </>
          )}
        </Async>
      </section>

      <section className="drawer-sec">
        <h3>Supporting evidence</h3>
        <BulletList list={d.supporting_evidence} />
        <Async state={ev}>
          {(e) => (
            <>
              <h4>Records at each stage</h4>
              <Table rows={Object.entries(e.stage_ledger || {})} rowKey={([k]) => k} empty="No stage ledger recorded." columns={[{ key: 'k', label: 'Stage', render: ([k]) => human(k) }, { key: 'v', label: 'Records', align: 'right', render: ([, v]) => fmtInt(v) }]} />
              {Object.keys(e.root_cause_quantitative_evidence?.error_distribution || {}).length > 0 && (
                <>
                  <h4>Rejection types</h4>
                  <Table rows={Object.entries(e.root_cause_quantitative_evidence.error_distribution)} rowKey={([k]) => k} columns={[{ key: 'k', label: 'Type', render: ([k]) => human(k) }, { key: 'v', label: 'Records', align: 'right', render: ([, v]) => fmtInt(v) }]} />
                </>
              )}
              {e.quarantine_sample?.length > 0 && (
                <>
                  <h4>Quarantined record sample</h4>
                  <Table rows={e.quarantine_sample} rowKey={(r) => r.id} columns={[{ key: 'record_identifier', label: 'Record' }, { key: 'stage', label: 'Stage', render: (r) => human(r.stage) }, { key: 'error_message', label: 'Error' }]} />
                </>
              )}
            </>
          )}
        </Async>
        <h4>Evidence not available</h4>
        <BulletList list={d.missing_evidence} />
      </section>

      <section className="drawer-sec">
        <h3>Historical comparison</h3>
        {others.length === 0 ? <Notice kind="empty" title="No other incidents to compare">This is the only anomaly recorded for this dataset.</Notice> : (
          <>
            <Facts items={[['Other incidents', fmtInt(others.length)], ['Same primary cause', fmtInt(same.length)], ['This incident loss', fmtPct(a.loss_rate_pct)], ['Average loss of others', fmtPct(avg)], ['Largest other loss', fmtPct(Math.max(...others.map((i) => i.loss_rate_pct ?? 0)))]]} />
            <Table rows={others.slice(0, 6)} rowKey={(r) => r.anomaly_id} columns={[{ key: 't', label: 'Detected', render: (r) => fmtDateTime(r.timestamp) }, { key: 'sev', label: 'Severity', render: (r) => <Pill value={r.severity} /> }, { key: 'm', label: 'Missing', align: 'right', render: (r) => fmtInt(r.missing_records) }, { key: 'l', label: 'Loss', align: 'right', render: (r) => fmtPct(r.loss_rate_pct) }]} />
          </>
        )}
      </section>

      <section className="drawer-sec">
        <h3>Recommended investigation steps</h3>
        <BulletList list={d.recommended_investigation_steps} />
      </section>
    </>
  );
}
