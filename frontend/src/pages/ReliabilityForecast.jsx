import { useState } from 'react';
import { Area, CartesianGrid, ComposedChart, Legend, Line, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import api from '../api.js';
import { useAsync, fmtInt, fmtNum, fmtPct, fmtDateTime } from '../hooks.js';
import { useDataset } from '../datasetContext.js';
import { useSource } from '../sourceContext.js';
import { Async, Facts, Kpi, Notice, PageHeader, Panel, Pill, Table } from '../components/ui.jsx';

const human = (k) => { const s = String(k ?? '').toLowerCase().replaceAll('_', ' '); return s.charAt(0).toUpperCase() + s.slice(1); };
const HORIZONS = [10, 20, 30, 50, 100];
const rel = (loss) => (loss == null ? null : 100 - loss); // reliability = 100 minus record loss rate, as defined by the backend
const slope = (ys) => {
  const v = ys.filter((y) => y != null);
  const n = v.length;
  if (n < 2) return null;
  const mx = (n - 1) / 2; const my = v.reduce((a, b) => a + b, 0) / n;
  let num = 0; let den = 0;
  v.forEach((y, i) => { num += (i - mx) * (y - my); den += (i - mx) ** 2; });
  return num / den;
};

export default function ReliabilityForecast() {
  const { name, dataset } = useDataset();
  const { source } = useSource();
  const [horizon, setHorizon] = useState(30);
  const [saves, setSaves] = useState(0);
  const [msg, setMsg] = useState(null);
  const fc = useAsync(() => api.forecasting(name, horizon), `fc-${name}-${horizon}`);
  const sev = useAsync(() => api.severity(name), `sev-${name}`);
  const history = useAsync(() => api.forecastHistory(name, 50), `fh-${name}-${saves}`);
  const save = async () => {
    if (!window.confirm(`Save this forecast to ${source.dbFile}? This writes one row to that database.`)) return;
    try {
      const r = await api.persistForecast(name, horizon);
      setMsg({ ok: true, text: `Saved forecast ${r.forecast_id}` });
      setSaves((n) => n + 1);
    } catch (e) { setMsg({ ok: false, text: e.message }); }
  };
  return (
    <>
      <PageHeader
        title="Reliability forecast" description={`${dataset.display_name}. Reliability is 100% minus the record loss rate.`}
        actions={(
          <>
            <label className="field"><span>Forecast horizon</span><select className="plain-select" value={horizon} onChange={(e) => setHorizon(Number(e.target.value))}>{HORIZONS.map((h) => <option key={h} value={h}>{h} runs</option>)}</select></label>
            <button type="button" className="btn" disabled={!source.canWrite} onClick={save} title={source.canWrite ? `Writes one row to ${source.dbFile}` : 'Saving writes to the database, so it is disabled for production runs'}>Save forecast snapshot</button>
          </>
        )}
      />
      {msg && <Notice kind={msg.ok ? 'empty' : 'error'} title={msg.text} />}
      <Async state={fc}>{(f) => <Content f={f} horizon={horizon} fallbackSeverity={sev.data?.current_severity} history={history} canWrite={source.canWrite} />}</Async>
    </>
  );
}

function Content({ f, horizon, fallbackSeverity, history, canWrite }) {
  const hist = f.historical_values || [];
  const proj = f.projected_values || [];
  const est = f.threshold_estimates || [];
  const policy = f.threshold_policy;
  const thresholds = Object.entries(policy?.thresholds || {});
  const critical = f.critical_reliability_threshold_pct;
  const insufficient = ['INSUFFICIENT_DATA', 'INSUFFICIENT_HISTORY'].includes(f.status);
  const risk = f.current_severity ?? fallbackSeverity;
  const degr = slope(hist.map((h) => rel(h.loss_rate_pct)));
  const breached = est.some((e) => e.already_breached);
  const main = est.find((e) => critical != null && e.reliability_threshold_pct != null && Math.abs(e.reliability_threshold_pct - critical) < 1e-6)
    || [...est].sort((a, b) => (a.estimated_runs_to_breach ?? 1e9) - (b.estimated_runs_to_breach ?? 1e9))[0];
  const range = main && main.optimistic_runs_to_breach != null && main.pessimistic_runs_to_breach != null ? `range ${fmtInt(main.optimistic_runs_to_breach)} to ${fmtInt(main.pessimistic_runs_to_breach)} runs` : null;
  const days = main?.estimated_days_to_breach != null ? `about ${fmtNum(main.estimated_days_to_breach, 1)} days` : `calendar: ${human(f.calendar_estimate_status)}`;

  const data = [
    ...hist.map((h, i) => ({ run: i + 1, observed: rel(h.loss_rate_pct) })),
    ...proj.map((p) => ({ run: hist.length + p.step, predicted: rel(p.loss_rate_pct), band: p.upper_bound_pct != null && p.lower_bound_pct != null ? [rel(p.upper_bound_pct), rel(p.lower_bound_pct)] : undefined })),
  ];
  if (hist.length && proj.length) data[hist.length - 1].predicted = data[hist.length - 1].observed;
  const thr = est.some((e) => e.reliability_threshold_pct != null)
    ? est.filter((e) => e.reliability_threshold_pct != null).map((e) => [e.threshold_name, e.reliability_threshold_pct])
    : thresholds.map(([n, v]) => [n, 100 - v]);
  const minData = Math.min(100, ...data.flatMap((d) => [d.observed, d.predicted, d.band?.[0]]).filter((v) => v != null));
  const nearest = thr.filter(([, r]) => r < minData).sort((a, b) => b[1] - a[1])[0];
  const base = nearest ? nearest[1] : minData;
  const yMin = Math.max(0, base - Math.max(0.2, (100 - base) * 0.15));
  const lines = thr.filter(([, r]) => (nearest ? r >= nearest[1] : true));

  return (
    <>
      {insufficient
        ? <Notice kind="na" title="Not enough run history to forecast">{f.narrative}</Notice>
        : <Panel title="Forecast summary"><div className="pill-row"><Pill value={f.status} />{f.horizon_breach_status && <Pill value={f.horizon_breach_status} />}</div><p>{f.narrative}</p></Panel>}

      <div className="kpi-grid kpi-gap">
        <Kpi label="Current reliability" value={fmtPct(f.current_reliability_pct)} hint={`Data quality index ${fmtNum(f.current_pipeline_dqi)}`} />
        <Kpi label="Reliability threshold" value={critical == null ? 'Not provided' : fmtPct(critical, 1)} hint="Configured critical threshold" />
        <Kpi label="Degradation rate" value={degr == null ? '—' : `${fmtNum(degr, 3)} pts/run`} hint={degr == null ? 'Needs at least 2 runs' : `Derived from ${hist.length} observed runs`} />
        <Kpi label="Predicted time to threshold" value={breached ? 'Breached' : main?.estimated_runs_to_breach != null ? `${fmtInt(main.estimated_runs_to_breach)} runs` : 'Not forecast'} hint={breached ? 'A threshold is already exceeded' : main?.estimated_runs_to_breach != null ? [range, days].filter(Boolean).join(', ') : human(f.horizon_breach_status ?? f.status)} />
        <Kpi label="Risk classification" value={risk ? <Pill value={risk} /> : '—'} hint={f.current_severity ? 'From forecast' : risk ? 'From severity analysis' : 'Not available'} />
      </div>

      <Panel title="Reliability: observed and predicted" subtitle={`Reliability by run with the prediction interval and configured thresholds. Horizon: ${horizon} runs.`}>
        {hist.length === 0 ? <Notice kind="na" title="No run history available" /> : (
          <div className="chart-box chart-tall">
            <ResponsiveContainer width="100%" height="100%">
              <ComposedChart data={data} margin={{ top: 8, right: 16, bottom: 0, left: 0 }}>
                <CartesianGrid stroke="#e3e8ef" vertical={false} />
                <XAxis dataKey="run" type="number" domain={['dataMin', 'dataMax']} allowDecimals={false} tick={{ fontSize: 11 }} />
                <YAxis domain={[yMin, 100]} tick={{ fontSize: 11 }} width={48} unit="%" tickFormatter={(v) => Number(v.toFixed(2))} />
                <Tooltip formatter={(v) => (Array.isArray(v) ? `${fmtNum(v[0])}% to ${fmtNum(v[1])}%` : `${fmtNum(v)}%`)} labelFormatter={(l) => `Run ${l}`} /><Legend />
                {lines.map(([n, r]) => <ReferenceLine key={n} y={r} stroke="#b83c0b" strokeDasharray="4 4" label={{ value: `${human(n)} ${fmtNum(r, 1)}%`, fontSize: 11, fill: '#b83c0b', position: 'insideBottomRight' }} />)}
                <Area type="monotone" dataKey="band" name="Prediction interval" stroke="none" fill="#2557d6" fillOpacity={0.15} isAnimationActive={false} />
                <Line type="monotone" dataKey="observed" name="Observed" stroke="#2557d6" strokeWidth={2} dot connectNulls />
                <Line type="monotone" dataKey="predicted" name="Predicted" stroke="#2557d6" strokeWidth={2} strokeDasharray="6 4" dot={false} connectNulls />
              </ComposedChart>
            </ResponsiveContainer>
          </div>
        )}
        {proj.length === 0 && hist.length > 0 && <p className="muted-text">No prediction is available, so only observed runs are plotted.</p>}
      </Panel>

      <Panel title="Thresholds and time to breach" subtitle="Expected run count, with the optimistic and pessimistic bounds from the prediction interval." flush>
        {thresholds.length === 0 ? <Notice kind="na" title="No threshold policy reported" /> : (
          <Table rows={thresholds} rowKey={([n]) => n} columns={[
            { key: 'n', label: 'Threshold', render: ([n]) => human(n) },
            { key: 'rel', label: 'Reliability threshold', align: 'right', render: ([n, v]) => fmtPct(est.find((x) => x.threshold_name === n)?.reliability_threshold_pct ?? 100 - v, 1) },
            { key: 'r', label: 'Expected runs to breach', align: 'right', render: ([n]) => { const e = est.find((x) => x.threshold_name === n); return e?.already_breached ? 'Breached' : e?.estimated_runs_to_breach != null ? fmtInt(e.estimated_runs_to_breach) : 'Not forecast'; } },
            { key: 'rg', label: 'Optimistic to pessimistic', align: 'right', render: ([n]) => { const e = est.find((x) => x.threshold_name === n); return e && e.optimistic_runs_to_breach != null && e.pessimistic_runs_to_breach != null ? `${fmtInt(e.optimistic_runs_to_breach)} to ${fmtInt(e.pessimistic_runs_to_breach)}` : '—'; } },
            { key: 'd', label: 'Estimated days', align: 'right', render: ([n]) => { const e = est.find((x) => x.threshold_name === n); return e?.estimated_days_to_breach != null ? fmtNum(e.estimated_days_to_breach, 1) : 'Not available'; } },
            { key: 's', label: 'Status', render: ([n]) => { const e = est.find((x) => x.threshold_name === n); if (!e) return <Pill tone="neutral">Not forecast</Pill>; if (e.already_breached) return <Pill tone="crit">Breached</Pill>; return e.within_horizon ? <Pill tone="warn">Within horizon</Pill> : <Pill tone="neutral">Beyond horizon</Pill>; } },
          ]} />
        )}
      </Panel>

      <div className="grid-2">
        <Panel title="Forecast model and uncertainty">
          {!f.primary_eval && !f.baseline_eval && f.uncertainty_rmse == null ? <Notice kind="na" title="No model evaluation yet">Evaluation needs more run history than is available.</Notice> : (
            <>
              <Facts items={[['Selected model', human(f.winning_model)], ['Refitted on full series', f.refitted_on_full_series ? 'Yes' : 'No'], ['Runs used', fmtInt(f.series_length)], ['Interval error (RMSE)', f.uncertainty_rmse == null ? null : fmtNum(f.uncertainty_rmse, 3)]]} />
              {f.uncertainty_note && <p className="muted-text">{f.uncertainty_note}</p>}
              <Table rows={[f.baseline_eval && { ...f.baseline_eval, role: 'Baseline' }, f.primary_eval && { ...f.primary_eval, role: 'Primary' }].filter(Boolean)} rowKey={(r) => r.role} columns={[
                { key: 'role', label: 'Role' }, { key: 'model_name', label: 'Model', render: (r) => human(r.model_name) },
                { key: 'mae', label: 'MAE', align: 'right', render: (r) => fmtNum(r.mae, 3) }, { key: 'rmse', label: 'RMSE', align: 'right', render: (r) => fmtNum(r.rmse, 3) },
                { key: 'tt', label: 'Train / test runs', align: 'right', render: (r) => `${r.train_size} / ${r.test_size}` },
              ]} />
            </>
          )}
        </Panel>
        <Panel title="Calendar estimate" subtitle="How run counts convert to days.">
          <Facts items={[['Status', f.calendar_estimate_status ? <Pill key="s" value={f.calendar_estimate_status} /> : null], ['Method', human(f.calendar_method)], ['Confidence', human(f.calendar_confidence)], ['Based on', human(f.calendar_provenance)], ['Scheduling', human(f.scheduling_reliability)], ['Days per run', f.estimated_calendar_days_per_run != null ? fmtNum(f.estimated_calendar_days_per_run, 4) : null]]} />
          {f.calendar_estimate_note && <p className="muted-text">{f.calendar_estimate_note}</p>}
          {policy && <p className="muted-text">Thresholds come from policy {human(policy.policy_name)}. {policy.is_official_government_standard ? '' : 'They are configured by this system and are not an official standard.'}</p>}
        </Panel>
      </div>

      <HistoryPanel state={history} canWrite={canWrite} />

      <Panel title="Observed run history" subtitle="Runs used by the forecast, oldest first (latest 50 shown)." flush>
        <Table rows={hist.slice(-50)} rowKey={(r) => r.run_id} empty="No usable runs for this dataset." columns={[
          { key: 'run_id', label: 'Execution ID' },
          { key: 'loss_rate_pct', label: 'Loss rate', align: 'right', render: (r) => fmtPct(r.loss_rate_pct) },
          { key: 'rel', label: 'Reliability', align: 'right', render: (r) => fmtPct(rel(r.loss_rate_pct)) },
          { key: 'dqi', label: 'Data quality index', align: 'right', render: (r) => fmtNum(r.dqi) },
        ]} />
      </Panel>

      {(f.limitation_notes?.length > 0 || f.pre_existing_source_quality_note) && (
        <Panel title="Limitations"><ul className="plain-list">{[...(f.limitation_notes || []), f.pre_existing_source_quality_note].filter(Boolean).map((n) => <li key={n}>{n}</li>)}</ul></Panel>
      )}
    </>
  );
}

function HistoryPanel({ state, canWrite }) {
  const [openId, setOpenId] = useState(null);
  return (
    <Panel title="Forecast history" subtitle="Saved forecasts, compared with the runs that followed them. Select a row for the comparison." flush>
      <Async state={state}>
        {(d) => {
          const rows = d?.history || [];
          const sel = rows.find((r) => r.forecast_id === openId);
          if (rows.length === 0) return <div className="panel-body"><Notice kind="empty" title="No forecasts saved yet">Saved snapshots appear here so past predictions can be checked against what happened.{canWrite ? '' : ' Saving is disabled for production runs.'}</Notice></div>;
          return (
            <>
              <Table rows={rows} rowKey={(r) => r.forecast_id} selectedKey={openId} onRowClick={(r) => setOpenId(r.forecast_id === openId ? null : r.forecast_id)} columns={[
                { key: 'created_at', label: 'Saved', render: (r) => fmtDateTime(r.created_at) },
                { key: 'status', label: 'Status', render: (r) => <Pill value={r.status} /> },
                { key: 'hb', label: 'Horizon outlook', render: (r) => (r.horizon_breach_status ? <Pill value={r.horizon_breach_status} /> : '—') },
                { key: 'series_length', label: 'Runs used', align: 'right', render: (r) => fmtInt(r.series_length) },
                { key: 'loss', label: 'Loss at the time', align: 'right', render: (r) => fmtPct(r.current_loss_rate_pct) },
                { key: 'model', label: 'Model', render: (r) => human(r.winning_model) },
                { key: 'rmse', label: 'RMSE', align: 'right', render: (r) => (r.rmse == null ? '—' : fmtNum(r.rmse, 3)) },
                { key: 'eb', label: 'Earliest breach', render: (r) => (r.earliest_breach_threshold ? `${human(r.earliest_breach_threshold)} in ${fmtInt(r.earliest_runs_to_breach)} runs` : 'None') },
                { key: 'o', label: 'Runs since', align: 'right', render: (r) => fmtInt(r.outcomes_observed_count) },
              ]} />
              {sel && (
                <div className="panel-body">
                  <h4 className="mini-h">Predicted vs actual loss for the runs after this forecast</h4>
                  <Table rows={sel.outcome_comparisons || []} rowKey={(c) => `${c.step}-${c.actual_run_id}`} empty="No runs have completed since this forecast was saved." columns={[
                    { key: 'step', label: 'Step', align: 'right' }, { key: 'actual_run_id', label: 'Actual run' },
                    { key: 'p', label: 'Predicted loss', align: 'right', render: (c) => fmtPct(c.predicted_loss_rate_pct) },
                    { key: 'a', label: 'Actual loss', align: 'right', render: (c) => fmtPct(c.actual_loss_rate_pct) },
                    { key: 'e', label: 'Absolute error', align: 'right', render: (c) => fmtPct(c.absolute_error_pct) },
                  ]} />
                </div>
              )}
            </>
          );
        }}
      </Async>
    </Panel>
  );
}
