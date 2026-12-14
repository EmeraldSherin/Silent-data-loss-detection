import { Fragment, useMemo, useState } from 'react';
import { CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import api from '../api.js';
import { useAsync, fmtInt, fmtNum, fmtPct, fmtDateTime, toneOf } from '../hooks.js';
import { useDataset } from '../datasetContext.js';
import { Async, Kpi, Notice, PageHeader, Panel, Pill, Table } from '../components/ui.jsx';

const human = (k) => { const s = String(k).replaceAll('_', ' '); return s.charAt(0).toUpperCase() + s.slice(1); };
const parse = (s) => { try { return JSON.parse(s || '{}'); } catch { return {}; } };
const dur = (a, b) => {
  const s = Math.round((new Date(b) - new Date(a)) / 1000);
  if (!Number.isFinite(s) || s < 0) return '—';
  return s >= 60 ? `${Math.floor(s / 60)}m ${s % 60}s` : `${s}s`;
};
const ago = (iso) => {
  const m = Math.round((Date.now() - new Date(iso)) / 60000);
  if (!Number.isFinite(m)) return '—';
  if (m < 60) return `${m} min ago`;
  return m < 1440 ? `${Math.round(m / 60)} h ago` : `${Math.round(m / 1440)} d ago`;
};
const gapTone = (got, want) => (want == null || got == null ? 'neutral' : got >= want ? 'ok' : 'warn');

async function loadProfile(name, runs) {
  const alias = runs[0]?.dataset_name; // runs also carry the source-side dataset name
  let p;
  try { p = await api.qualityProfileLatest(name); } catch (e) {
    if (!alias || alias === name) throw e;
    p = await api.qualityProfileLatest(alias);
  }
  if (!runs.some((r) => r.run_id === p.run_id)) throw new Error('The latest stored quality profile belongs to a different dataset.');
  return p;
}

function Facts({ items }) {
  return <dl className="facts">{items.map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v ?? '—'}</dd></div>)}</dl>;
}
function Bar({ label, value, pct, right }) {
  return (
    <div className="bar-row">
      <span className="bar-label">{label}</span>
      <span className="bar"><span className="bar-fill" style={{ width: `${Math.max(0, Math.min(100, pct ?? 0))}%` }} /></span>
      <span className="bar-value">{right ?? fmtInt(value)}</span>
    </div>
  );
}

export default function PipelineHealth() {
  const { name, dataset } = useDataset();
  const runs = useAsync(() => api.runs(name), `runs-${name}`);
  return (
    <>
      <PageHeader title="Pipeline health" description={`${dataset.display_name} (${dataset.source_system})`} />
      <Async state={runs}>
        {(data) => (Array.isArray(data) && data.length
          ? <Body key={name} name={name} raw={data} />
          : <Notice kind="empty" title="No pipeline runs recorded for this dataset">Run the pipeline for this dataset to see its health here.</Notice>)}
      </Async>
    </>
  );
}

function Body({ name, raw }) {
  const runs = useMemo(() => [...raw].sort((a, b) => new Date(b.start_time) - new Date(a.start_time)), [raw]);
  const [pickedId, setPicked] = useState(null);
  const run = runs.find((r) => r.run_id === pickedId) || runs[0];
  const meta = parse(run.metadata_json);
  const stages = useAsync(() => api.stageBreakdown(run.run_id, name), `st-${run.run_id}`);
  const quarantine = useAsync(() => (run.rejected > 0 ? api.quarantine(run.run_id, name) : Promise.resolve([])), `qr-${run.run_id}`);
  const profile = useAsync(() => loadProfile(name, runs), `qp-${name}`);
  const p = profile.data;
  const overall = p?.summary?.overall_status;

  const flow = [
    { title: 'Ingestion', big: fmtInt(run.extracted), sub: `of ${fmtInt(run.expected)} expected`, tone: gapTone(run.extracted, run.expected), label: run.extracted >= run.expected ? 'Complete' : 'Gap' },
    { title: 'Preprocessing', big: fmtInt(run.transformed), sub: `of ${fmtInt(run.extracted)} extracted`, tone: gapTone(run.transformed, run.extracted), label: run.transformed >= run.extracted ? 'Complete' : 'Gap' },
    { title: 'Validation', big: fmtInt(run.validated), sub: `${fmtInt(run.rejected)} rejected`, tone: gapTone(run.validated, run.transformed), label: run.validated >= run.transformed ? 'Complete' : 'Gap' },
    { title: 'Quality monitoring', big: fmtNum(p?.data_quality_index ?? run.dqi_approx), sub: 'data quality index', tone: overall ? toneOf(overall) : 'neutral', label: overall ? String(overall).replaceAll('_', ' ') : 'No profile' },
  ];
  const chart = [...runs].reverse().map((r) => ({ t: new Date(r.start_time).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' }), DQI: r.dqi_approx, 'Loss rate %': r.loss_rate_pct }));
  const counts = [['Expected', run.expected], ['Extracted', run.extracted], ['Transformed', run.transformed], ['Validated', run.validated], ['Persisted', run.persisted]];

  return (
    <>
      <p className="run-note">Showing run <strong>{run.run_id}</strong>. Select another row in execution history to switch.</p>
      <div className="kpi-grid">
        <Kpi label="Run status" value={<Pill value={run.status} />} hint={`Started ${fmtDateTime(run.start_time)}`} />
        <Kpi label="Data quality index" value={fmtNum(p?.data_quality_index ?? run.dqi_approx)} hint={`Source: ${run.dqi_source ?? 'not stated'}`} />
        <Kpi label="Record loss rate" value={fmtPct(run.loss_rate_pct)} hint={`${fmtInt(run.missing)} missing records`} />
        <Kpi label="Records persisted" value={fmtInt(run.persisted)} hint={`of ${fmtInt(run.expected)} expected`} />
        <Kpi label="Last completed" value={ago(run.end_time)} hint={fmtDateTime(run.end_time)} />
      </div>

      <Panel title="Pipeline stages" subtitle="Ingestion, preprocessing and validation status is derived from record-count gaps between stages. Quality monitoring status is reported by the backend.">
        <div className="flow">
          {flow.map((s, i) => (
            <Fragment key={s.title}>
              {i > 0 && <span className="flow-link" aria-hidden="true" />}
              <div className={`stage stage-${s.tone}`}>
                <span className="stage-title">{s.title}</span>
                <span className="stage-big">{s.big}</span>
                <span className="stage-sub">{s.sub}</span>
                <Pill tone={s.tone}>{s.label}</Pill>
              </div>
            </Fragment>
          ))}
        </div>
      </Panel>

      <div className="grid-2">
        <Panel title="Source vs processed records" subtitle="Bars are relative to expected records.">
          {counts.map(([l, v]) => <Bar key={l} label={l} value={v} pct={run.expected ? (v / run.expected) * 100 : 0} />)}
          <Facts items={[['Rejected', fmtInt(run.rejected)], ['Missing', fmtInt(run.missing)], ['Failed', fmtInt(run.failed)]]} />
        </Panel>
        <Panel title="Stage ledger" subtitle="Record counts at each lifecycle stage. Status is derived by the backend from count drops between stages." flush>
          <Async state={stages}>{(d) => <Table columns={[{ key: 'stage', label: 'Stage', render: (r) => human(r.stage.toLowerCase()) }, { key: 'count', label: 'Records', align: 'right', render: (r) => fmtInt(r.count) }, { key: 'status', label: 'Status', render: (r) => (r.derived_status ? <Pill value={r.derived_status} /> : '—') }]} rows={d?.stages} rowKey={(r) => r.stage} empty="No stage ledger entries for this run." />}</Async>
        </Panel>
      </div>

      <div className="grid-2">
        <Panel title="Quality and loss across runs" subtitle="Data quality index and record loss rate for each run of this dataset.">
          {runs.length < 2 ? <Notice kind="empty" title="A trend needs at least two runs" /> : (
            <div className="chart-box">
              <ResponsiveContainer width="100%" height="100%">
                <LineChart data={chart} margin={{ top: 8, right: 8, bottom: 0, left: 0 }}>
                  <CartesianGrid stroke="#e3e8ef" vertical={false} />
                  <XAxis dataKey="t" tick={{ fontSize: 11 }} minTickGap={24} />
                  <YAxis yAxisId="l" domain={[0, 100]} tick={{ fontSize: 11 }} width={36} />
                  <YAxis yAxisId="r" orientation="right" tick={{ fontSize: 11 }} width={36} />
                  <Tooltip /><Legend />
                  <Line yAxisId="l" type="monotone" dataKey="DQI" stroke="#2557d6" strokeWidth={2} dot />
                  <Line yAxisId="r" type="monotone" dataKey="Loss rate %" stroke="#b83c0b" strokeWidth={2} dot />
                </LineChart>
              </ResponsiveContainer>
            </div>
          )}
        </Panel>
        <Panel title="Data freshness" subtitle="The backend defines no freshness SLA, so only timestamps are shown.">
          <Facts items={[['Last run finished', `${fmtDateTime(run.end_time)} (${ago(run.end_time)})`], ['Run duration', dur(run.start_time, run.end_time)], ['Quality profile created', p ? fmtDateTime(p.created_at) : profile.loading ? 'Loading…' : 'Not available'], ['Source checksum', meta.source_checksum ? `${meta.source_checksum.slice(0, 16)}…` : null]]} />
        </Panel>
      </div>

      <Panel title="Execution history" subtitle={`${runs.length} runs for this dataset${runs.length > 50 ? ', showing the latest 50' : ''}`} flush>
        <Table
          rows={runs.slice(0, 50)} rowKey={(r) => r.run_id} selectedKey={run.run_id} onRowClick={(r) => setPicked(r.run_id)}
          columns={[
            { key: 'run_id', label: 'Run' },
            { key: 'status', label: 'Status', render: (r) => <Pill value={r.status} /> },
            { key: 'start_time', label: 'Started', render: (r) => fmtDateTime(r.start_time) },
            { key: 'dur', label: 'Duration', render: (r) => dur(r.start_time, r.end_time) },
            { key: 'expected', label: 'Expected', align: 'right', render: (r) => fmtInt(r.expected) },
            { key: 'persisted', label: 'Persisted', align: 'right', render: (r) => fmtInt(r.persisted) },
            { key: 'rejected', label: 'Rejected', align: 'right', render: (r) => fmtInt(r.rejected) },
            { key: 'loss', label: 'Loss', align: 'right', render: (r) => fmtPct(r.loss_rate_pct) },
            { key: 'dqi', label: 'DQI', align: 'right', render: (r) => fmtNum(r.dqi_approx) },
          ]}
        />
      </Panel>

      <Async state={profile}>
        {(prof) => <Quality p={prof} run={run} meta={meta} quarantine={quarantine} isLatest={prof.run_id === run.run_id} />}
      </Async>
    </>
  );
}

function Quality({ p, run, meta, quarantine, isLatest }) {
  const dims = Object.entries(p.dimension_scores || {});
  const uniq = p.dimension_scores?.Uniqueness?.metrics || {};
  const valid = p.dimension_scores?.Validity;
  const dist = p.dimension_scores?.Distribution;
  const s = p.summary || {};
  const nulls = Object.entries(p.column_null_rates || {}).sort((a, b) => b[1] - a[1]);
  const infl = p.null_rate_inflation || {};
  const comps = Object.entries(dist?.metrics?.numeric_comparisons || {});
  const patterns = new Map();
  (dist?.observations || []).forEach((o) => { const k = o.replace(/[\d.]+/g, '#'); const g = patterns.get(k) || { n: 0, sample: o }; g.n += 1; patterns.set(k, g); });
  const groups = {};
  (Array.isArray(quarantine.data) ? quarantine.data : []).forEach((r) => { const g = (groups[r.error_type] ||= { n: 0, msg: r.error_message }); g.n += 1; });
  const srcDup = meta.inventory_row_count != null && meta.inventory_unique_ids != null ? meta.inventory_row_count - meta.inventory_unique_ids : null;

  return (
    <>
      {!isLatest && <Notice kind="na" title="Quality profile is for the latest run">Profiles are only available for the most recent run ({p.run_id}), so the sections below do not change when you select an older run.</Notice>}
      <div className="grid-2">
        <Panel title="Data quality metrics" subtitle={`Profile for run ${p.run_id}`}>
          <Facts items={[['Data quality index', fmtNum(p.data_quality_index)], ['Overall status', s.overall_status ? <Pill key="o" value={s.overall_status} /> : null], ['Defects found', fmtInt(s.total_defects_count)], ['Records evaluated', fmtInt(p.evaluated_records_count)], ['Baseline', s.baseline_available ? `v${s.baseline_version} (${String(s.baseline_approval_status).toLowerCase()})` : 'Not available']]} />
          {dims.map(([k, d]) => <Bar key={k} label={`${k} (weight ${d.weight})`} pct={d.score} right={`${fmtNum(d.score)}${d.passed ? '' : ` · ${fmtInt(d.defects_count)} defects`}`} />)}
        </Panel>
        <Panel title="Missing values" subtitle="Null rate per column, with inflation versus baseline.">
          {nulls.length === 0 ? <Notice kind="na" /> : (
            <>
              {nulls.every(([, v]) => !v) && <Notice kind="empty" title="No missing values in any profiled column" />}
              <Table rows={nulls.slice(0, 12)} rowKey={([c]) => c} columns={[{ key: 'c', label: 'Column', render: ([c]) => c }, { key: 'v', label: 'Null rate', align: 'right', render: ([, v]) => fmtPct(v) }, { key: 'i', label: 'Inflation', align: 'right', render: ([c]) => fmtPct(infl[c]) }]} />
            </>
          )}
        </Panel>
      </div>

      <div className="grid-2">
        <Panel title="Duplicates" subtitle="Uniqueness of the identifier field, plus source inventory.">
          <Facts items={[['Identifier field', uniq.identifier_field], ['Duplicate records', fmtInt(uniq.duplicate_records_count)], ['Missing identifiers', fmtInt(uniq.missing_identifiers_count)], ['Uniqueness score', fmtNum(p.dimension_scores?.Uniqueness?.score)], ['Source rows', fmtInt(meta.inventory_row_count)], ['Source unique IDs', fmtInt(meta.inventory_unique_ids)], ['Source duplicates', fmtInt(srcDup)]]} />
        </Panel>
        <Panel title="Schema validation" subtitle="Validity checks and records rejected during validation (selected run).">
          {valid ? <Facts items={[['Validity', <Pill key="v" value={valid.passed ? 'PASSED' : 'FAILED'} />], ['Score', fmtNum(valid.score)], ...Object.entries(valid.metrics || {}).filter(([k]) => k !== 'batch_count').map(([k, v]) => [human(k), typeof v === 'number' ? fmtInt(v) : String(v)])]} /> : <Notice kind="na" />}
          <Async state={quarantine}>
            {() => (run.rejected > 0
              ? <Table rows={Object.entries(groups)} rowKey={([k]) => k} columns={[{ key: 'k', label: 'Rejection type', render: ([k]) => k }, { key: 'n', label: 'Records', align: 'right', render: ([, g]) => fmtInt(g.n) }, { key: 'm', label: 'Example message', render: ([, g]) => g.msg }]} />
              : <Notice kind="empty" title="No records were rejected in this run" />)}
          </Async>
        </Panel>
      </div>

      <Panel title="Distribution comparison" subtitle="Observed values against the approved baseline.">
        {!dist ? <Notice kind="na" /> : (
          <>
            <Facts items={[['Distribution score', fmtNum(dist.score)], ['State coverage', fmtPct(dist.metrics?.state_coverage_pct)], ['District coverage', fmtPct(dist.metrics?.district_coverage_pct)], ['Baseline comparison', dist.metrics?.baseline_comparison_available ? 'Available' : 'Not available']]} />
            {comps.length === 0 ? <Notice kind="na" title="No numeric comparison reported for this dataset" /> : (
              <Table rows={comps} rowKey={([f]) => f} columns={[
                { key: 'f', label: 'Field', render: ([f]) => f },
                { key: 'n', label: 'n observed / baseline', align: 'right', render: ([, c]) => `${fmtInt(c.observed_count)} / ${fmtInt(c.baseline_count)}` },
                { key: 'bm', label: 'Mean (baseline → observed)', align: 'right', render: ([, c]) => `${fmtNum(c.baseline_mean)} → ${fmtNum(c.observed_mean)}` },
                { key: 'md', label: 'Mean drift', align: 'right', render: ([, c]) => fmtPct(c.mean_drift_pct) },
                { key: 'bs', label: 'Std dev (baseline → observed)', align: 'right', render: ([, c]) => `${fmtNum(c.baseline_std)} → ${fmtNum(c.observed_std)}` },
                { key: 'sd', label: 'Std drift', align: 'right', render: ([, c]) => fmtPct(c.std_drift_pct) },
                { key: 'st', label: 'Status', render: ([, c]) => <Pill value={c.status} /> },
              ]} />
            )}
            {patterns.size > 0 && (
              <ul className="obs">{[...patterns.values()].sort((a, b) => b.n - a.n).slice(0, 5).map((g) => <li key={g.sample}>{g.sample} <Pill tone="neutral">{`flagged ${fmtInt(g.n)}×`}</Pill></li>)}</ul>
            )}
          </>
        )}
      </Panel>
    </>
  );
}
