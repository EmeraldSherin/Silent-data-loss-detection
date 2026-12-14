import { useState } from 'react';
import {
  Area,
  CartesianGrid,
  ComposedChart,
  Legend,
  Line,
  ReferenceLine,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import api from '../api.js';
import { useAsync, fmtInt, fmtNum, fmtPct, fmtDateTime } from '../hooks.js';
import { useDataset } from '../datasetContext.js';
import { Async, Facts, Kpi, Notice, PageHeader, Panel, Pill } from '../components/ui.jsx';

const human = (k) => {
  const s = String(k ?? '').toLowerCase().replaceAll('_', ' ');
  return s.charAt(0).toUpperCase() + s.slice(1);
};
const HORIZONS = [10, 20, 30, 50, 100];
const rel = (loss) => (loss == null ? null : 100 - loss);

export default function ReliabilityForecast() {
  const { name, dataset, datasets, isAllRuns, selectedRun } = useDataset();
  const [horizon, setHorizon] = useState(30);
  const targetName = !isAllRuns && selectedRun ? (selectedRun.canonical_dataset || selectedRun.dataset_name || name) : name;
  const targetDataset = datasets.find((d) => d.dataset_name === targetName) || dataset;
  const activeRun = !isAllRuns ? selectedRun : null;

  const fc = useAsync(() => api.forecasting(targetName, horizon), `fc-${targetName}-${horizon}`);
  const history = useAsync(() => api.forecastHistory(targetName, 50), `fh-${targetName}`);

  return (
    <>
      <PageHeader
        title="Reliability Forecast"
        description={
          activeRun
            ? `${targetDataset?.display_name ?? targetName} · Highlighting pipeline ${activeRun.run_id}. Reliability is 100% minus record loss rate.`
            : `${targetDataset?.display_name ?? targetName}. Reliability is 100% minus record loss rate.`
        }
        actions={
          <label className="field">
            <span>Forecast horizon</span>
            <select
              className="plain-select"
              value={horizon}
              onChange={(e) => setHorizon(Number(e.target.value))}
            >
              {HORIZONS.map((h) => (
                <option key={h} value={h}>{h} runs</option>
              ))}
            </select>
          </label>
        }
      />
      <Async state={fc}>
        {(f) => <Content f={f} horizon={horizon} history={history} activeRun={activeRun} />}
      </Async>
    </>
  );
}

function Content({ f, horizon, history, activeRun }) {
  const hist = f.historical_values || [];
  const proj = f.projected_values || [];
  const est = f.threshold_estimates || [];
  const policy = f.threshold_policy;
  const critical = f.critical_reliability_threshold_pct;
  const insufficient = ['INSUFFICIENT_DATA', 'INSUFFICIENT_HISTORY'].includes(f.status);
  const breached = est.some((e) => e.already_breached);
  const isExpCadence = f.calendar_provenance === 'EXPERIMENT_BASED_ESTIMATE';

  const main =
    est.find((e) => critical != null && e.reliability_threshold_pct != null && Math.abs(e.reliability_threshold_pct - critical) < 1e-6) ||
    [...est].sort((a, b) => (a.estimated_runs_to_breach ?? 1e9) - (b.estimated_runs_to_breach ?? 1e9))[0];

  const data = [
    ...hist.map((h, i) => ({ run: i + 1, observed: rel(h.loss_rate_pct) })),
    ...proj.map((p) => ({
      run: hist.length + p.step,
      predicted: rel(p.loss_rate_pct),
      band: p.upper_bound_pct != null && p.lower_bound_pct != null ? [rel(p.upper_bound_pct), rel(p.lower_bound_pct)] : undefined,
    })),
  ];
  if (hist.length && proj.length) data[hist.length - 1].predicted = data[hist.length - 1].observed;

  const thr = est.filter((e) => e.reliability_threshold_pct != null).map((e) => [e.threshold_name, e.reliability_threshold_pct]);
  const minData = Math.min(100, ...data.flatMap((d) => [d.observed, d.predicted, d.band?.[0]]).filter((v) => v != null));
  const base = Math.min(minData, ...(thr.length ? thr.map(([, r]) => r) : [90]));
  const yMin = Math.max(0, Math.floor(base - Math.max(1, (100 - base) * 0.15)));

  const pointRunsLabel = breached
    ? '0 runs (Breached)'
    : main?.estimated_runs_to_breach != null
    ? `${fmtInt(main.estimated_runs_to_breach)} runs`
    : 'Not crossed in horizon';

  const daysLabel =
    main?.already_breached
      ? '0 days (Already breached)'
      : main?.estimated_days_to_breach != null
      ? `${fmtNum(main.estimated_days_to_breach, 4)} days`
      : 'Not provided by backend';

  const optLabel = main?.optimistic_runs_to_breach != null ? `${fmtInt(main.optimistic_runs_to_breach)} runs` : 'Not crossed';
  const pessLabel = main?.pessimistic_runs_to_breach != null ? `${fmtInt(main.pessimistic_runs_to_breach)} runs` : 'Not crossed';

  const selectedHistIdx = activeRun ? hist.findIndex((h) => h.run_id === activeRun.run_id) : -1;
  const displayDqi = activeRun?.dqi_approx ?? f.current_pipeline_dqi ?? f.current_dqi;
  const displayLoss = activeRun?.loss_rate_pct ?? f.current_loss_rate_pct;
  const displayRel = displayLoss != null ? 100 - displayLoss : f.current_reliability_pct;

  return (
    <>
      <div className="kpi-grid">
        <Kpi
          label={activeRun ? 'Selected run DQI' : 'Current DQI'}
          value={fmtNum(displayDqi)}
          tone={(displayDqi ?? 0) >= 85 ? 'ok' : 'warn'}
          hint={activeRun ? activeRun.run_id : `Source: ${f.dqi_source || 'DQI_PROXY'}`}
        />
        <Kpi
          label={activeRun ? 'Selected run loss rate' : 'Current loss rate'}
          value={fmtPct(displayLoss)}
          tone={(displayLoss ?? 0) > 5 ? 'bad' : (displayLoss ?? 0) > 0 ? 'warn' : 'ok'}
          hint={activeRun ? `Status: ${activeRun.status}` : undefined}
        />
        <Kpi
          label={activeRun ? 'Selected run reliability' : 'Current reliability'}
          value={fmtPct(displayRel)}
          tone={(displayRel ?? 100) >= (critical ?? 90) ? 'ok' : 'crit'}
          hint={activeRun ? `${fmtInt(activeRun.persisted)} / ${fmtInt(activeRun.expected)} persisted` : undefined}
        />
        <Kpi
          label="Forecast status"
          value={<Pill value={f.horizon_breach_status || f.status} />}
          tone={breached ? 'crit' : f.horizon_breach_status === 'POSSIBLE_BREACH_WITHIN_HORIZON' ? 'warn' : 'info'}
          hint={`${fmtInt(f.series_length)} historical runs`}
        />
      </div>

      {insufficient ? (
        <Notice kind="na" title="Insufficient historical runs to forecast">{f.narrative}</Notice>
      ) : (
        <Panel
          title="Reliability projection"
          subtitle={`Historical reliability vs. projected trajectory and heuristic residual bounds (Horizon: ${horizon} runs).`}
        >
          {hist.length === 0 ? (
            <Notice kind="na" title="No run history available" />
          ) : (
            <div className="chart-box chart-tall">
              <ResponsiveContainer width="100%" height="100%">
                <ComposedChart data={data} margin={{ top: 10, right: 18, bottom: 0, left: 0 }}>
                  <CartesianGrid stroke="#e8e1d5" vertical={false} />
                  <XAxis dataKey="run" type="number" domain={['dataMin', 'dataMax']} allowDecimals={false} tick={{ fontSize: 11 }} />
                  <YAxis domain={[yMin, 100]} tick={{ fontSize: 11 }} width={46} unit="%" />
                  <Tooltip
                    formatter={(v) => (Array.isArray(v) ? `${fmtNum(v[0])}% to ${fmtNum(v[1])}%` : `${fmtNum(v)}%`)}
                    labelFormatter={(l) => `Run ${l}`}
                  />
                  <Legend />
                  {critical != null && (
                    <ReferenceLine
                      y={critical}
                      stroke="#9a2219"
                      strokeDasharray="4 4"
                      label={{ value: `Critical ${fmtNum(critical, 1)}%`, fontSize: 11, fill: '#9a2219', position: 'insideBottomRight' }}
                    />
                  )}
                  {selectedHistIdx >= 0 && (
                    <ReferenceLine
                      x={selectedHistIdx + 1}
                      stroke="#1e293b"
                      strokeDasharray="3 3"
                      label={{ value: activeRun.run_id, fontSize: 10, fill: '#1e293b', position: 'insideTopLeft' }}
                    />
                  )}
                  <Area type="monotone" dataKey="band" name="Heuristic residual band" stroke="none" fill="#b85d3b" fillOpacity={0.14} isAnimationActive={false} />
                  <Line type="monotone" dataKey="observed" name="Historical reliability" stroke="#2e6f56" strokeWidth={2.2} dot={false} connectNulls />
                  <Line type="monotone" dataKey="predicted" name="Projected reliability" stroke="#b85d3b" strokeWidth={2.2} strokeDasharray="6 4" dot={false} connectNulls />
                </ComposedChart>
              </ResponsiveContainer>
            </div>
          )}
        </Panel>
      )}

      <Panel
        title="Time-to-threshold"
        subtitle={
          isExpCadence
            ? 'Calendar days reflect rapid experiment execution cadence (EXPERIMENT_BASED_ESTIMATE), not operational pipeline scheduling.'
            : 'Estimated runs and calendar time until critical threshold breach.'
        }
        actions={isExpCadence ? <Pill tone="warn">Experiment cadence estimate</Pill> : null}
      >
        <div className="forecast-grid">
          <div className="fc-card">
            <span>Critical threshold</span>
            <strong>{critical != null ? fmtPct(critical, 1) : 'Not provided'}</strong>
            <small>{policy ? human(policy.policy_name) : 'Configured SLA boundary'}</small>
          </div>
          <div className="fc-card">
            <span>Estimated runs to breach</span>
            <strong>{pointRunsLabel}</strong>
            <small>Point forecast</small>
          </div>
          <div className="fc-card">
            <span>Estimated days to breach</span>
            <strong>{daysLabel}</strong>
            <small>{human(f.calendar_estimate_status)}</small>
          </div>
          <div className="fc-card">
            <span>Optimistic estimate</span>
            <strong>{optLabel}</strong>
            <small>Lower residual bound</small>
          </div>
          <div className="fc-card">
            <span>Pessimistic estimate</span>
            <strong>{pessLabel}</strong>
            <small>Upper residual bound</small>
          </div>
          <div className="fc-card">
            <span>Breach status</span>
            <div style={{ margin: '6px 0 4px' }}><Pill value={f.horizon_breach_status || f.status} /></div>
            <small>{f.winning_model ? human(f.winning_model) : 'No model fit'}</small>
          </div>
        </div>

        {(f.primary_eval || f.baseline_eval) && (
          <Facts
            items={[
              ['Winning model', human(f.winning_model)],
              ['Interval RMSE', f.uncertainty_rmse != null ? fmtNum(f.uncertainty_rmse, 4) : '—'],
              ['Baseline MAE / RMSE', f.baseline_eval ? `${fmtNum(f.baseline_eval.mae, 3)} / ${fmtNum(f.baseline_eval.rmse, 3)}` : '—'],
              ['Primary MAE / RMSE', f.primary_eval ? `${fmtNum(f.primary_eval.mae, 3)} / ${fmtNum(f.primary_eval.rmse, 3)}` : '—'],
            ]}
          />
        )}
      </Panel>

      <Panel title="Forecast history" subtitle="Saved forecast snapshots and observed post-forecast outcomes.">
        <Async state={history}>
          {(d) => {
            const rows = d?.history || [];
            if (rows.length === 0) {
              return <Notice kind="empty" title="No saved forecast snapshots yet" />;
            }
            return (
              <div className="history-grid">
                {rows.map((r) => (
                  <div key={r.forecast_id} className="history-card">
                    <div className="history-card-head">
                      <Pill value={r.horizon_breach_status || r.status} />
                      <small className="muted-text">{fmtDateTime(r.created_at)}</small>
                    </div>
                    <strong style={{ fontSize: 12.5, color: 'var(--navy)' }}>{r.forecast_id}</strong>
                    <div className="run-card-metrics">
                      <div><span>Runs used</span><strong>{fmtInt(r.series_length)}</strong></div>
                      <div><span>Loss</span><strong>{fmtPct(r.current_loss_rate_pct)}</strong></div>
                      <div><span>Outcomes</span><strong>{fmtInt(r.outcomes_observed_count)}</strong></div>
                    </div>
                    <div className="muted-text" style={{ margin: 0, fontSize: 12 }}>
                      Model: {human(r.winning_model)} {r.rmse != null ? `· RMSE ${fmtNum(r.rmse, 3)}` : ''}
                    </div>
                  </div>
                ))}
              </div>
            );
          }}
        </Async>
      </Panel>
    </>
  );
}
