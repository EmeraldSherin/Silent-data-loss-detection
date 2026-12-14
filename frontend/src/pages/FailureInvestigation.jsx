import { useMemo, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import api from '../api.js';
import { useAsync, fmtInt, fmtNum, fmtPct, fmtDateTime } from '../hooks.js';
import { useDataset } from '../datasetContext.js';
import { Async, Drawer, Facts, Kpi, Notice, PageHeader, Panel, Pill, Table } from '../components/ui.jsx';

const human = (k) => {
  const s = String(k ?? '').toLowerCase().replaceAll('_', ' ');
  return s.charAt(0).toUpperCase() + s.slice(1);
};
const RANK = ['LOW', 'MEDIUM', 'HIGH', 'CRITICAL'];
const SEVERITIES = ['ALL', ...[...RANK].reverse()];
const SEV_COLORS = { CRITICAL: '#9a2219', HIGH: '#b84a2b', MEDIUM: '#c78812', LOW: '#2e6f56' };
const primaryCause = (a) => a.diagnosis?.ranked_causes?.[0]?.cause_code;

const ENTITY_TO_DATASET = {
  'Hospital Directory': 'canonical_hospital_directory',
  'Aadhaar Enrolment': 'canonical_aadhar',
  'Aadhaar Demographic': 'canonical_aadhar_demographic',
  'Commodity Stock': 'commodity_stock_canonical',
};

const inferDatasetForAnomaly = (a, runDatasetMap) => {
  if (runDatasetMap[a.run_id]) return runDatasetMap[a.run_id];
  const prefix = String(a.affected_entity || '').split('/')[0].trim();
  return ENTITY_TO_DATASET[prefix] || undefined;
};

export default function FailureInvestigation() {
  const { selectedFilter, isAll, dataset, runs, isAllRuns, selectedRunId, selectedRun } = useDataset();
  const activeRunDs = !isAllRuns && selectedRun ? (selectedRun.canonical_dataset || selectedRun.dataset_name) : undefined;
  const dsParam = activeRunDs || (isAll ? undefined : selectedFilter);
  const [params, setParams] = useSearchParams();
  const list = useAsync(() => api.anomalies({ datasetName: dsParam, limit: 200 }), `an-${dsParam ?? 'ALL'}`);
  const severity = useAsync(() => (dsParam ? api.severity(dsParam) : Promise.resolve(null)), `sev-${dsParam ?? 'ALL'}`);
  const open = (id) => setParams(id ? { incident: id } : {});

  const runDatasetMap = useMemo(() => {
    const map = {};
    (Array.isArray(runs) ? runs : []).forEach((r) => {
      map[r.run_id] = r.canonical_dataset || r.dataset_name;
    });
    return map;
  }, [runs]);

  const subtitle = !isAllRuns && selectedRun
    ? `Detected anomalies for pipeline ${selectedRun.run_id} (${activeRunDs ?? selectedFilter}).`
    : isAll
    ? 'Detected anomalies across all datasets. Select an incident card to inspect root cause and evidence.'
    : `Detected anomalies for ${dataset?.display_name ?? selectedFilter}. Select an incident card for full investigation.`;

  return (
    <>
      <PageHeader title="Failure Investigation" description={subtitle} />
      <Async state={list}>
        {(data) => {
          const allItems = Array.isArray(data) ? data : [];
          const scopedItems = isAllRuns ? allItems : allItems.filter((i) => i.run_id === selectedRunId);
          return scopedItems.length ? (
            <Content
              key={`${dsParam ?? 'ALL'}-${selectedRunId}`}
              items={scopedItems}
              sev={severity}
              runDatasetMap={runDatasetMap}
              selectedId={params.get('incident')}
              open={open}
            />
          ) : (
            <Notice kind="empty" title={isAllRuns ? 'No anomalies detected' : `No anomalies detected for ${selectedRunId}`}>
              {isAllRuns
                ? 'Anomalies appear here when a pipeline run experiences record loss or validation quarantines.'
                : 'This pipeline execution completed without recorded anomalies. Select "All Pipelines" or another run to inspect incidents.'}
            </Notice>
          );
        }}
      </Async>
    </>
  );
}

function Content({ items, sev, runDatasetMap, selectedId, open }) {
  const [filter, setFilter] = useState('ALL');
  const [page, setPage] = useState(0);
  const pageSize = 12;

  const rows = useMemo(
    () => (filter === 'ALL' ? items : items.filter((i) => i.severity === filter)),
    [items, filter],
  );
  const totalPages = Math.max(1, Math.ceil(rows.length / pageSize));
  const safePage = Math.min(page, totalPages - 1);
  const visible = rows.slice(safePage * pageSize, (safePage + 1) * pageSize);

  const selected = items.find((i) => i.anomaly_id === selectedId);
  const top = items.reduce((m, i) => (RANK.indexOf(i.severity) > RANK.indexOf(m) ? i.severity : m), 'LOW');
  const s = sev.data;

  const sevDist = useMemo(
    () =>
      RANK.map((level) => ({
        name: human(level),
        key: level,
        value: items.filter((i) => i.severity === level).length,
        color: SEV_COLORS[level],
      })).filter((d) => d.value > 0),
    [items],
  );

  const trendData = useMemo(() => {
    const itemRunIds = new Set(items.map((i) => i.run_id));
    const source = s?.snapshots?.length
      ? s.snapshots
          .filter((x) => itemRunIds.has(x.run_id))
          .map((x) => ({
            run_id: x.run_id,
            t: new Date(x.timestamp).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' }),
            loss: x.loss_rate_pct,
          }))
      : [];
    if (source.length > 0) return source;
    return [...items]
      .slice(0, 40)
      .reverse()
      .map((i) => ({
        run_id: i.run_id,
        t: new Date(i.timestamp).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' }),
        loss: i.loss_rate_pct ?? 0,
      }));
  }, [s, items]);

  return (
    <>
      <div className="kpi-grid">
        <Kpi label="Detected anomalies" value={fmtInt(items.length)} tone={items.length > 0 ? 'warn' : 'ok'} hint={`${fmtInt(items.filter((i) => i.status === 'OPEN').length)} open`} />
        <Kpi label="Highest severity" value={<Pill value={top} />} tone={top === 'CRITICAL' || top === 'HIGH' ? 'bad' : 'warn'} />
        <Kpi label="Peak data loss" value={fmtPct(Math.max(...items.map((i) => i.loss_rate_pct ?? 0)))} tone="bad" />
        <Kpi
          label="Unpersisted records"
          value={fmtInt(items.reduce((t, i) => t + (i.missing_records ?? 0), 0))}
          hint={`${fmtInt(items.reduce((t, i) => t + (i.quarantined_records ?? 0), 0))} quarantined`}
        />
      </div>

      <div className="grid-2">
        <Panel title="Severity distribution" subtitle="Proportion of detected incidents by severity tier.">
          <div className="chart-box">
            <ResponsiveContainer width="100%" height="100%">
              <PieChart>
                <Pie data={sevDist} dataKey="value" nameKey="name" innerRadius={58} outerRadius={92} paddingAngle={3}>
                  {sevDist.map((entry) => (
                    <Cell key={entry.key} fill={entry.color} />
                  ))}
                </Pie>
                <Tooltip formatter={(v) => `${fmtInt(v)} incidents`} />
              </PieChart>
            </ResponsiveContainer>
          </div>
          <div className="legend">
            {sevDist.map((d) => (
              <span key={d.key}>
                <i className="lg" style={{ background: d.color, borderColor: d.color }} />
                {d.name}: {fmtInt(d.value)}
              </span>
            ))}
          </div>
        </Panel>

        <Panel title="Anomaly loss trend" subtitle="Record loss rate across recent anomalous executions.">
          {trendData.length === 0 ? (
            <Notice kind="na" title="No run history reported" />
          ) : (
            <div className="chart-box">
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={trendData} margin={{ top: 8, right: 12, bottom: 0, left: 0 }}>
                  <CartesianGrid stroke="#e8e1d5" vertical={false} />
                  <XAxis dataKey="t" tick={{ fontSize: 11 }} minTickGap={24} />
                  <YAxis tick={{ fontSize: 11 }} width={40} unit="%" />
                  <Tooltip formatter={(v) => `${v}%`} labelFormatter={(l, p) => p?.[0]?.payload?.run_id ?? l} />
                  <Bar dataKey="loss" name="Loss rate %" radius={[4, 4, 0, 0]}>
                    {trendData.map((x) => (
                      <Cell key={x.run_id} fill={x.run_id === selected?.run_id ? '#9a2219' : '#c9886b'} />
                    ))}
                  </Bar>
                </BarChart>
              </ResponsiveContainer>
            </div>
          )}
        </Panel>
      </div>

      <Panel
        title="Detected incident cards"
        subtitle={`Showing ${fmtInt(rows.length)} incident(s). Click any card to inspect ranked root causes, stage evidence, and AI explanation.`}
        actions={
          <div className="explorer-controls">
            <select
              className="plain-select"
              aria-label="Filter by severity"
              value={filter}
              onChange={(e) => {
                setFilter(e.target.value);
                setPage(0);
              }}
            >
              {SEVERITIES.map((v) => (
                <option key={v} value={v}>
                  {v === 'ALL' ? 'All severities' : human(v)}
                </option>
              ))}
            </select>
            {totalPages > 1 && (
              <>
                <button type="button" className="btn btn-quiet" disabled={safePage === 0} onClick={() => setPage((p) => Math.max(0, p - 1))}>
                  Prev
                </button>
                <span className="muted-text">Page {safePage + 1} / {totalPages}</span>
                <button type="button" className="btn btn-quiet" disabled={safePage >= totalPages - 1} onClick={() => setPage((p) => Math.min(totalPages - 1, p + 1))}>
                  Next
                </button>
              </>
            )}
          </div>
        }
      >
        {visible.length === 0 ? (
          <Notice kind="empty" title="No anomalies match this severity" />
        ) : (
          <div className="run-grid">
            {visible.map((r) => (
              <button
                key={r.anomaly_id}
                type="button"
                className={`run-card ${r.anomaly_id === selectedId ? 'active' : ''}`}
                onClick={() => open(r.anomaly_id)}
              >
                <div className="run-card-head">
                  <span className="run-card-id" title={r.run_id}>{r.run_id}</span>
                  <Pill value={r.severity} />
                </div>
                <div className="run-card-meta">
                  <span>{r.affected_entity?.split('/')[0]?.trim()}</span>
                  <span>{fmtDateTime(r.timestamp)}</span>
                </div>
                <div className="muted-text" style={{ margin: 0, fontWeight: 500, color: 'var(--navy)' }}>
                  {r.title}
                </div>
                <div className="run-card-metrics">
                  <div><span>Actual / Exp</span><strong>{fmtInt(r.observed_records)} / {fmtInt(r.expected_records)}</strong></div>
                  <div><span>Loss</span><strong>{fmtPct(r.loss_rate_pct)}</strong></div>
                  <div><span>DQI</span><strong>{fmtNum(r.dqi)}</strong></div>
                </div>
              </button>
            ))}
          </div>
        )}
      </Panel>

      <Drawer open={!!selected} onClose={() => open(null)} title={selected?.title} subtitle={selected ? selected.affected_entity : ''}>
        {selected && <Detail a={selected} items={items} runDataset={inferDatasetForAnomaly(selected, runDatasetMap)} />}
      </Drawer>
    </>
  );
}

function BulletList({ list }) {
  return list?.length ? (
    <ul className="plain-list">{list.map((x) => <li key={x}>{x}</li>)}</ul>
  ) : (
    <p className="muted-text">None reported.</p>
  );
}

function Detail({ a, items, runDataset }) {
  const d = a.diagnosis || {};
  const ev = useAsync(() => api.anomalyEvidence(a.anomaly_id, runDataset), `ev-${a.anomaly_id}-${runDataset}`);
  const rc = useAsync(() => api.rootCause(a.run_id, runDataset), `rc-${a.run_id}-${runDataset}`);
  const expl = useAsync(() => api.runExplanation(a.run_id, runDataset), `expl-${a.run_id}-${runDataset}`);
  const others = items.filter((i) => i.anomaly_id !== a.anomaly_id);
  const same = others.filter((i) => primaryCause(i) && primaryCause(i) === primaryCause(a));
  const avg = others.length ? others.reduce((t, i) => t + (i.loss_rate_pct ?? 0), 0) / others.length : null;

  return (
    <>
      <div className="drawer-tags">
        <Pill value={a.severity} />
        <Pill value={a.status} />
        <span className="muted-text">Detected {fmtDateTime(a.timestamp)}</span>
      </div>
      <section className="drawer-sec">
        <h3>Incident summary</h3>
        <Facts
          items={[
            ['Dataset', a.affected_entity],
            ['Source system', a.source_system],
            ['Execution ID', a.run_id],
            ['Anomaly type', a.title],
            ['Detection method', 'Not provided by backend'],
            ['Expected records', fmtInt(a.expected_records)],
            ['Actual records', fmtInt(a.observed_records)],
            ['Missing records', fmtInt(a.missing_records)],
            ['Quarantined records', fmtInt(a.quarantined_records)],
            ['Data loss', fmtPct(a.loss_rate_pct)],
            ['Data quality index', fmtNum(a.dqi)],
            ['Reconciliation', a.reconciliation_discrepancy],
          ]}
        />
        {d.detected && <p>{d.detected}</p>}
        {d.quantified_deviation && <p className="muted-text">{d.quantified_deviation}</p>}
      </section>

      <section className="drawer-sec">
        <h3>Root-cause ranking</h3>
        {(d.ranked_causes || []).length === 0 ? (
          <Notice kind="na" title="No ranked causes reported" />
        ) : (
          <ol className="causes">
            {d.ranked_causes.map((c) => (
              <li key={`${c.rank}-${c.cause_code}`}>
                <div className="cause-head">
                  <span className="rank">{c.rank}</span>
                  <strong>{human(c.cause_code)}</strong>
                  <Pill value={c.confidence} />
                  <Pill tone="neutral">{human(c.stage_origin)}</Pill>
                </div>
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
              <Facts
                items={[
                  ['Primary cause', human(r.primary_cause)],
                  ['Confidence', <Pill key="c" value={r.confidence} />],
                  ['Silent failure', r.is_silent_failure ? 'Yes' : 'No'],
                  ['Affected stages', (r.affected_stages || []).map(human).join(', ')],
                ]}
              />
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
              <Table
                rows={Object.entries(e.stage_ledger || {})}
                rowKey={([k]) => k}
                empty="No stage ledger recorded."
                columns={[
                  { key: 'k', label: 'Stage', render: ([k]) => human(k) },
                  { key: 'v', label: 'Records', align: 'right', render: ([, v]) => fmtInt(v) },
                ]}
              />
              {Object.keys(e.root_cause_quantitative_evidence?.error_distribution || {}).length > 0 && (
                <>
                  <h4>Rejection types</h4>
                  <Table
                    rows={Object.entries(e.root_cause_quantitative_evidence.error_distribution)}
                    rowKey={([k]) => k}
                    columns={[
                      { key: 'k', label: 'Type', render: ([k]) => human(k) },
                      { key: 'v', label: 'Records', align: 'right', render: ([, v]) => fmtInt(v) },
                    ]}
                  />
                </>
              )}
              {e.quarantine_sample?.length > 0 && (
                <>
                  <h4>Quarantined record sample</h4>
                  <Table
                    rows={e.quarantine_sample}
                    rowKey={(r) => r.id}
                    columns={[
                      { key: 'record_identifier', label: 'Record' },
                      { key: 'stage', label: 'Stage', render: (r) => human(r.stage) },
                      { key: 'error_message', label: 'Error' },
                    ]}
                  />
                </>
              )}
            </>
          )}
        </Async>
      </section>

      <section className="drawer-sec">
        <h3>Run explanation</h3>
        <Async state={expl}>
          {(ex) => (
            <>
              <Facts
                items={[
                  ['Provider mode', human(ex.provider_mode)],
                  ['Generated at', ex.generated_at ? fmtDateTime(ex.generated_at) : 'Not provided by backend'],
                ]}
              />
              <p>{ex.executive_summary}</p>
            </>
          )}
        </Async>
      </section>

      <section className="drawer-sec">
        <h3>Historical comparison & recommendations</h3>
        {others.length > 0 && (
          <Facts
            items={[
              ['Other incidents', fmtInt(others.length)],
              ['Same primary cause', fmtInt(same.length)],
              ['Average other loss', fmtPct(avg)],
            ]}
          />
        )}
        <BulletList list={d.recommended_investigation_steps} />
      </section>
    </>
  );
}
