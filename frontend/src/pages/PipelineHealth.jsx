import { Fragment, useMemo } from 'react';
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Legend,
  Line,
  LineChart,
  ReferenceLine,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import api from '../api.js';
import { useAsync, fmtInt, fmtNum, fmtPct, fmtDateTime, toneOf } from '../hooks.js';
import { useDataset } from '../datasetContext.js';
import { Kpi, Notice, PageHeader, Panel, Pill } from '../components/ui.jsx';

const DATASET_LABELS = {
  canonical_hospital_directory: 'Hospital Directory',
  canonical_aadhar: 'Aadhaar Enrolment',
  canonical_aadhar_demographic: 'Aadhaar Demographic',
  commodity_stock_canonical: 'Commodity Stock',
};

const runDataset = (r) => r.canonical_dataset || r.dataset_name || 'canonical_hospital_directory';
const dsLabel = (r) => DATASET_LABELS[runDataset(r)] || runDataset(r);
const gapTone = (got, want) => (want == null || got == null ? 'neutral' : got >= want ? 'ok' : 'warn');

export default function PipelineHealth() {
  const { selectedFilter, isAll, dataset, runs, runsLoading, runsError, selectedRun } = useDataset();
  const subtitle = isAll
    ? 'Monitoring individual pipeline executions across all four canonical datasets'
    : `${dataset?.display_name ?? selectedFilter} (${dataset?.source_system ?? ''})`;

  return (
    <>
      <PageHeader title="Pipeline Health" description={subtitle} />
      {runsLoading && runs.length === 0 ? (
        <Notice kind="loading" />
      ) : runsError && runs.length === 0 ? (
        <Notice kind="error">{runsError.message}</Notice>
      ) : runs.length && selectedRun ? (
        <Body sorted={runs} run={selectedRun} />
      ) : (
        <Notice kind="empty" title="No pipeline runs recorded">
          Execute a transfer or experiment run to see individual pipeline executions here.
        </Notice>
      )}
    </>
  );
}

function Body({ sorted, run }) {
  const runCanon = runDataset(run);

  const stagesState = useAsync(() => api.stageBreakdown(run.run_id, runCanon), `st-${run.run_id}-${runCanon}`);

  // Horizontal Pipeline Stage Flow (preserving backend stage count derivation)
  const flow = [
    {
      title: 'Ingestion',
      backendStage: 'EXTRACTED',
      big: fmtInt(run.extracted),
      sub: `of ${fmtInt(run.expected)} expected`,
      tone: gapTone(run.extracted, run.expected),
      badge: `${run.extracted >= run.expected ? 'Complete' : 'Drop'} (Derived)`,
    },
    {
      title: 'Preprocessing',
      backendStage: 'TRANSFORMED',
      big: fmtInt(run.transformed),
      sub: `of ${fmtInt(run.extracted)} extracted`,
      tone: gapTone(run.transformed, run.extracted),
      badge: `${run.transformed >= run.extracted ? 'Complete' : 'Drop'} (Derived)`,
    },
    {
      title: 'Validation',
      backendStage: 'VALIDATED',
      big: fmtInt(run.validated),
      sub: `${fmtInt(run.rejected)} quarantined`,
      tone: gapTone(run.validated, run.transformed),
      badge: `${run.validated >= run.transformed ? 'Complete' : 'Quarantined'} (Derived)`,
    },
    {
      title: 'Quality Monitoring',
      backendStage: 'QUALITY_PROFILE',
      big: fmtNum(run.dqi_approx),
      sub: `DQI (${run.dqi_source || 'DQI_PROXY'})`,
      tone: (run.dqi_approx ?? 0) >= 85 ? 'ok' : (run.dqi_approx ?? 0) >= 60 ? 'warn' : 'bad',
      badge: 'Recorded',
    },
    {
      title: 'Persistence',
      backendStage: 'PERSISTED',
      big: fmtInt(run.persisted),
      sub: `of ${fmtInt(run.validated)} validated`,
      tone: gapTone(run.persisted, run.validated),
      badge: `${run.persisted >= run.validated ? 'Complete' : 'Drop'} (Derived)`,
    },
  ];

  // Record Flow Funnel Bar Data
  const funnelData = [
    { stage: 'Expected', count: run.expected ?? 0, fill: '#475569' },
    { stage: 'Extracted', count: run.extracted ?? 0, fill: '#2e6f56' },
    { stage: 'Transformed', count: run.transformed ?? 0, fill: '#5b8a72' },
    { stage: 'Validated', count: run.validated ?? 0, fill: '#b85d3b' },
    { stage: 'Persisted', count: run.persisted ?? 0, fill: '#1e293b' },
  ];

  // Reliability Trend across individual runs (chronological window including selected run)
  const trendData = useMemo(() => {
    const idx = sorted.findIndex((r) => r.run_id === run.run_id);
    const windowSize = 60;
    const start = idx >= windowSize ? Math.max(0, idx - Math.floor(windowSize / 2)) : 0;
    return sorted
      .slice(start, start + windowSize)
      .reverse()
      .map((r) => ({
        run_id: r.run_id,
        dataset: dsLabel(r),
        t: new Date(r.start_time).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' }),
        DQI: r.dqi_approx != null ? Number(Number(r.dqi_approx).toFixed(2)) : null,
        'Loss %': r.loss_rate_pct != null ? Number(Number(r.loss_rate_pct).toFixed(2)) : 0,
      }));
  }, [sorted, run.run_id]);

  // Evidence-based Key Insights (max 3)
  const insights = useMemo(() => {
    const out = [];
    const drops = [
      ['Extraction', Math.max(0, (run.expected ?? 0) - (run.extracted ?? 0))],
      ['Preprocessing', Math.max(0, (run.extracted ?? 0) - (run.transformed ?? 0))],
      ['Validation', Math.max(0, (run.transformed ?? 0) - (run.validated ?? 0))],
      ['Transport / Persistence', Math.max(0, (run.validated ?? 0) - (run.persisted ?? 0))],
    ].sort((a, b) => b[1] - a[1]);

    if (drops[0][1] > 0) {
      out.push({
        tone: 'warn',
        title: `Largest drop-off at ${drops[0][0]}`,
        text: `${fmtInt(drops[0][1])} records dropped during ${drops[0][0].toLowerCase()} in ${run.run_id}.`,
      });
    } else {
      out.push({
        tone: 'ok',
        title: 'Zero stage record drop-off',
        text: `All ${fmtInt(run.expected)} expected records reached persistence in ${run.run_id}.`,
      });
    }

    const worst = sorted.reduce((m, r) => ((r.loss_rate_pct ?? 0) > (m.loss_rate_pct ?? 0) ? r : m), sorted[0]);
    if (worst) {
      out.push({
        tone: (worst.loss_rate_pct ?? 0) > 5 ? 'warn' : 'ok',
        title: `Peak loss rate: ${fmtPct(worst.loss_rate_pct)}`,
        text: `Observed in ${worst.run_id} (${dsLabel(worst)}).`,
      });
    }

    if (sorted.length >= 2) {
      const latestDqi = sorted[0].dqi_approx;
      const prevDqi = sorted[1].dqi_approx;
      if (latestDqi != null && prevDqi != null) {
        const delta = latestDqi - prevDqi;
        out.push({
          tone: delta < -2 ? 'warn' : 'ok',
          title: `Recent DQI change: ${delta >= 0 ? '+' : ''}${fmtNum(delta)} pts`,
          text: `${fmtNum(prevDqi)} → ${fmtNum(latestDqi)} across the two newest runs.`,
        });
      }
    }
    return out.slice(0, 3);
  }, [run, sorted]);

  return (
    <>
      <div className="kpi-grid">
        <Kpi
          label="Selected run status"
          value={<Pill value={run.status} />}
          tone={toneOf(run.status)}
          hint={`${run.run_id} · ${dsLabel(run)}`}
        />
        <Kpi
          label="Data quality index"
          value={fmtNum(run.dqi_approx)}
          tone={(run.dqi_approx ?? 0) >= 85 ? 'ok' : 'warn'}
          hint={`Source: ${run.dqi_source || 'DQI_PROXY'}`}
        />
        <Kpi
          label="Record loss rate"
          value={fmtPct(run.loss_rate_pct)}
          tone={(run.loss_rate_pct ?? 0) > 5 ? 'bad' : (run.loss_rate_pct ?? 0) > 0 ? 'warn' : 'ok'}
          hint={`${fmtInt(run.missing)} unpersisted of ${fmtInt(run.expected)}`}
        />
        <Kpi
          label="Records persisted"
          value={fmtInt(run.persisted)}
          tone={gapTone(run.persisted, run.expected)}
          hint={`Started ${fmtDateTime(run.start_time)}`}
        />
      </div>

      <Panel
        title="Pipeline stage flow"
        subtitle={`Selected execution: ${run.run_id} (${dsLabel(run)}). Stage count checks are derived from stage tallies; quality monitoring reflects the stored profile.`}
      >
        <div className="flow">
          {flow.map((s, i) => (
            <Fragment key={s.title}>
              {i > 0 && <span className="flow-link" aria-hidden="true" />}
              <div className={`stage stage-${s.tone}`}>
                <span className="stage-title">{s.title}</span>
                <span className="stage-big">{s.big}</span>
                <span className="stage-sub">{s.sub}</span>
                <Pill tone={s.tone}>{s.badge}</Pill>
              </div>
            </Fragment>
          ))}
        </div>
        {stagesState.data?.stages?.length > 0 && (
          <p className="muted-text" style={{ marginTop: 10 }}>
            Recorded stage ledger ({stagesState.data.stages.map((st) => `${st.stage}: ${fmtInt(st.count)}`).join(' · ')})
          </p>
        )}
      </Panel>

      <div className="grid-2">
        <Panel title="Record flow funnel" subtitle="Expected through persisted record counts for the selected run.">
          <div className="chart-box">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={funnelData} layout="vertical" margin={{ top: 6, right: 20, bottom: 4, left: 20 }}>
                <CartesianGrid stroke="#e8e1d5" horizontal={false} />
                <XAxis type="number" tick={{ fontSize: 11 }} />
                <YAxis type="category" dataKey="stage" width={92} tick={{ fontSize: 12 }} />
                <Tooltip formatter={(v) => fmtInt(v)} />
                <Bar dataKey="count" name="Records" radius={[0, 6, 6, 0]}>
                  {funnelData.map((entry) => (
                    <Cell key={entry.stage} fill={entry.fill} />
                  ))}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        </Panel>

        <Panel title="Reliability trend across runs" subtitle="Data Quality Index and record loss rate across individual executions (highlighting the selected pipeline run).">
          <div className="chart-box">
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={trendData} margin={{ top: 8, right: 16, bottom: 0, left: 0 }}>
                <CartesianGrid stroke="#e8e1d5" vertical={false} />
                <XAxis
                  dataKey="run_id"
                  tick={{ fontSize: 11 }}
                  minTickGap={26}
                  tickFormatter={(id) => trendData.find((d) => d.run_id === id)?.t || id}
                />
                <YAxis yAxisId="left" domain={[0, 100]} tick={{ fontSize: 11 }} width={36} />
                <YAxis yAxisId="right" orientation="right" tick={{ fontSize: 11 }} width={40} unit="%" />
                <Tooltip labelFormatter={(id, p) => (p?.[0]?.payload ? `${p[0].payload.run_id} (${p[0].payload.dataset})` : id)} />
                <Legend />
                <ReferenceLine yAxisId="left" x={run.run_id} stroke="#b85d3b" strokeDasharray="4 4" />
                <Line yAxisId="left" type="monotone" dataKey="DQI" stroke="#2e6f56" strokeWidth={2} dot={false} />
                <Line yAxisId="right" type="monotone" dataKey="Loss %" stroke="#b85d3b" strokeWidth={2} dot={false} />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </Panel>
      </div>

      <Panel title="Key insights" subtitle="Evidence-based observations from the selected run and recent execution history.">
        <div className="insight-grid">
          {insights.map((ins) => (
            <div key={ins.title} className={`insight-card ${ins.tone}`}>
              <strong>{ins.title}</strong>
              <p>{ins.text}</p>
            </div>
          ))}
        </div>
      </Panel>
    </>
  );
}
