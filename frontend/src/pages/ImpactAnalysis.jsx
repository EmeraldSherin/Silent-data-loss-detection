import { useMemo, useState } from 'react';
import api from '../api.js';
import { useAsync, fmtInt, fmtPct, fmtDateTime } from '../hooks.js';
import { useDataset } from '../datasetContext.js';
import { reach } from '../lineageUtils.js';
import LineageGraph from '../components/LineageGraph.jsx';
import { Async, Facts, Kpi, Notice, PageHeader, Panel, Pill, Table } from '../components/ui.jsx';

const human = (k) => { const s = String(k ?? '').toLowerCase().replaceAll('_', ' '); return s.charAt(0).toUpperCase() + s.slice(1); };
const PRIORITY = { P0_CRITICAL: 'crit', P1_HIGH: 'bad', P2_MEDIUM: 'warn' };
const METRICS = [['expected_records', 'Expected records'], ['persisted_records', 'Persisted records'], ['missing_records', 'Missing records'], ['quarantined_records', 'Quarantined records'], ['loss_rate_pct', 'Loss rate'], ['data_quality_index', 'Data quality index']];

export default function ImpactAnalysis() {
  const { name, dataset, datasets, isAllRuns, selectedRun, selectRun } = useDataset();
  const targetName = !isAllRuns && selectedRun ? (selectedRun.canonical_dataset || selectedRun.dataset_name || name) : name;
  const targetDataset = datasets.find((d) => d.dataset_name === targetName) || dataset;
  const runs = useAsync(() => api.runs(targetName), `runs-${targetName}`);
  return (
    <>
      <PageHeader title="Impact analysis & AI insights" description={`Downstream impact and explanation for ${targetDataset?.display_name ?? targetName}`} />
      <Async state={runs}>
        {(data) => (Array.isArray(data) && data.length
          ? <Body key={targetName} name={targetName} raw={data} activeRunId={!isAllRuns ? selectedRun?.run_id : null} onSelectRun={selectRun} />
          : <Notice kind="empty" title="No pipeline runs recorded for this dataset">Impact analysis needs at least one run.</Notice>)}
      </Async>
    </>
  );
}

function Body({ name, raw, activeRunId, onSelectRun }) {
  const runs = useMemo(() => [...raw].sort((a, b) => new Date(b.start_time) - new Date(a.start_time)), [raw]);
  const [pickedId, setPicked] = useState(null);
  const run = runs.find((r) => r.run_id === (activeRunId || pickedId)) || runs[0];
  const graph = useAsync(() => api.lineageGraph(name), `lg-${name}`);
  const impact = useAsync(() => api.lineageImpact(run.run_id, name), `li-${run.run_id}`);
  const ai = useAsync(() => api.runExplanation(run.run_id, name), `ai-${run.run_id}`);
  const [showFields, setShowFields] = useState(false);
  const [nodeId, setNodeId] = useState(null);
  const impacts = useMemo(() => Object.fromEntries((impact.data?.consumer_impacts || []).map((c) => [`CONSUMER_${c.consumer_id}`, c])), [impact.data]);

  return (
    <>
      <div className="toolbar">
        <label className="field"><span>Analysed run</span>
          <select
            className="plain-select"
            value={run.run_id}
            onChange={(e) => {
              setPicked(e.target.value);
              onSelectRun?.(e.target.value);
            }}
          >
            {runs.map((r) => <option key={r.run_id} value={r.run_id}>{r.run_id} ({fmtDateTime(r.start_time)})</option>)}
          </select>
        </label>
      </div>

      <h2 className="section-title">Data lineage and downstream impact</h2>
      <Async state={impact}>{(i) => <ImpactSummary i={i} />}</Async>

      <Async state={graph}>
        {(g) => {
          const node = g.nodes.find((n) => n.id === nodeId);
          const r = node ? reach(node.id, g.edges) : null;
          const names = (set) => g.nodes.filter((n) => set.has(n.id) && n.type === 'DOWNSTREAM_CONSUMER').map((n) => n.label.replace('Consumer: ', ''));
          const imp = node ? impacts[node.id] : null;
          return (
            <>
              <Panel
                title="Dependency graph" subtitle={`${g.source_file} through ${g.total_nodes} nodes and ${g.total_edges} links. Select a node to trace its upstream and downstream dependencies.`}
                actions={<label className="check"><input type="checkbox" checked={showFields} onChange={(e) => setShowFields(e.target.checked)} /> Show field-level lineage</label>}
              >
                <LineageGraph nodes={g.nodes} edges={g.edges} impacts={impacts} selectedId={nodeId} onSelect={setNodeId} showFields={showFields} />
                <div className="legend">
                  <span><i className="lg lg-stage" />Pipeline stage</span><span><i className="lg lg-store" />Storage</span>
                  <span><i className="lg lg-consumer" />Downstream consumer</span><span><i className="lg lg-impacted" />Affected in this run</span>
                </div>
              </Panel>
              {node && (
                <Panel title={node.label} subtitle={human(node.type)}>
                  <Facts items={[['Agency', node.agency || null], ['Upstream nodes', fmtInt(r.up.size)], ['Downstream nodes', fmtInt(r.down.size)], ['Downstream consumers', names(r.down).join(', ') || null], ['Upstream consumers', names(r.up).join(', ') || null]]} />
                  {node.description && <p className="muted-text">{node.description}</p>}
                  {imp && (
                    <Facts items={[['Records at risk', fmtInt(imp.estimated_records_at_risk)], ['SLA breach risk', imp.sla_breach_risk == null ? null : String(imp.sla_breach_risk)], ['Required fields affected', (imp.affected_required_fields || []).join(', ') || 'None'], ['Operational consequence', imp.operational_consequence], ['Mitigation', imp.mitigation_action]]} />
                  )}
                </Panel>
              )}
            </>
          );
        }}
      </Async>

      <Async state={impact}>
        {(i) => (i.consumer_impacts?.length > 0 && (
          <Panel title="Affected consumers" subtitle="Select a row to trace it in the graph." flush>
            <Table rows={i.consumer_impacts} rowKey={(c) => c.consumer_id} selectedKey={nodeId?.replace('CONSUMER_', '')} onRowClick={(c) => setNodeId(`CONSUMER_${c.consumer_id}`)} columns={[
              { key: 'consumer_name', label: 'Consumer' }, { key: 'agency', label: 'Agency' },
              { key: 'fields', label: 'Required fields affected', render: (c) => (c.affected_required_fields || []).join(', ') || 'None' },
              { key: 'rec', label: 'Records at risk', align: 'right', render: (c) => fmtInt(c.estimated_records_at_risk) },
              { key: 'sla', label: 'SLA breach risk', render: (c) => (c.sla_breach_risk == null ? 'Not provided' : String(c.sla_breach_risk)) },
            ]} />
          </Panel>
        ))}
      </Async>

      <h2 className="section-title">AI explanation and recommendations</h2>
      <Async state={ai}>{(e) => <Explanation e={e} />}</Async>
    </>
  );
}

function ImpactSummary({ i }) {
  const risk = (i.consumer_impacts || []).map((c) => c.estimated_records_at_risk).filter((v) => v != null);
  const atRisk = risk.length ? risk.reduce((a, b) => a + b, 0) : null;
  const districts = i.affected_districts || [];
  return (
    <>
      <div className="kpi-grid">
        <Kpi label="Affected consumers" value={`${fmtInt(i.impacted_consumer_count)} of ${fmtInt(i.total_consumer_count)}`} hint="Configured downstream consumers" />
        <Kpi label="Records at risk" value={atRisk == null ? 'Not provided' : fmtInt(atRisk)} hint={atRisk == null ? 'No consumer estimate reported' : 'Sum of consumer estimates'} />
        <Kpi label="Blast radius" value={fmtPct(i.overall_blast_radius_pct)} hint="Share of records affected" />
        <Kpi label="Record loss" value={fmtPct(i.record_loss_percentage)} hint={`${fmtInt(i.dropped_records_count)} dropped, ${fmtInt(i.quarantined_records_count)} quarantined`} />
      </div>
      <Panel title="Impact summary" subtitle={`${i.dataset_name} (${i.source_system}), run ${i.run_id}`}>
        <p>{i.executive_summary}</p>
        {i.mitigation_summary && <p className="muted-text">{i.mitigation_summary}</p>}
        <Facts items={[['Affected dataset', i.dataset_name], ['Compromised attributes', (i.compromised_attributes || []).join(', ') || 'None'], ['Affected districts', districts.length ? `${districts.slice(0, 8).join(', ')}${districts.length > 8 ? ` and ${districts.length - 8} more` : ''}` : 'None'], ['Unexplained missing records', fmtInt(i.unexplained_missing_records_count)], ['Duplicate records', fmtInt(i.duplicate_records_count)], ['Reports', 'Not modelled; consumers are the lowest level provided']]} />
        {i.external_impact_disclaimer && <p className="muted-text">{i.external_impact_disclaimer}</p>}
      </Panel>
    </>
  );
}

function Explanation({ e }) {
  const llm = e.provider_mode !== 'DETERMINISTIC_RULES';
  const m = e.cited_metrics || {};
  return (
    <>
      <Panel title="Failure summary" subtitle={`Run ${e.run_id}`} actions={<Pill tone={llm ? 'info' : 'neutral'}>{llm ? human(e.provider_mode) : 'Rule-based explanation'}</Pill>}>
        <p>{e.executive_summary}</p>
        <p className="muted-text">{e.pipeline_condition}</p>
        <Facts items={[['Confidence', e.confidence_level], ['Explanation generated', e.generated_at ? fmtDateTime(e.generated_at) : 'Not provided by backend']]} />
        {e.detected_anomalies?.length > 0 && <ul className="plain-list">{e.detected_anomalies.map((a) => <li key={a}>{a}</li>)}</ul>}
        <Facts items={METRICS.filter(([k]) => m[k] != null).map(([k, l]) => [l, k === 'loss_rate_pct' ? fmtPct(m[k]) : typeof m[k] === 'number' ? fmtInt(m[k]) : m[k]])} />
      </Panel>

      <div className="grid-2">
        <Panel title="Probable causes and evidence">
          {(e.evidence_backed_causes || []).length === 0 ? <Notice kind="na" title="No causes reported" /> : (
            <ol className="causes">
              {e.evidence_backed_causes.map((c) => (
                <li key={c.cause_code}>
                  <div className="cause-head"><strong>{human(c.cause_code)}</strong><Pill value={c.confidence} />{(c.stage || []).filter((s) => s !== 'NONE').map((s) => <Pill key={s} tone="neutral">{human(s)}</Pill>)}</div>
                  <p>{c.summary}</p>
                  {c.contributing_factors?.length > 0 && <ul className="plain-list">{c.contributing_factors.map((f) => <li key={f}>{f}</li>)}</ul>}
                </li>
              ))}
            </ol>
          )}
          {e.missing_telemetry?.length > 0 && (<><h4 className="mini-h">Telemetry not available</h4><ul className="plain-list">{e.missing_telemetry.map((t) => <li key={t}>{t}</li>)}</ul></>)}
        </Panel>
        <Panel title="Predicted downstream impact">
          <p>{e.downstream_impact_summary}</p>
          <h4 className="mini-h">Reliability outlook</h4>
          <p className="muted-text">{e.reliability_assessment}</p>
          <p className="muted-text">{e.time_to_threshold_summary}</p>
        </Panel>
      </div>

      <Panel title="Recommended corrective actions" flush>
        <Table rows={e.immediate_actions} rowKey={(a) => a.action} empty="No corrective actions reported." columns={[
          { key: 'priority', label: 'Priority', render: (a) => <Pill tone={PRIORITY[a.priority] || 'neutral'}>{human(a.priority)}</Pill> },
          { key: 'category', label: 'Category', render: (a) => human(a.category) }, { key: 'action', label: 'Action' }, { key: 'rationale', label: 'Why' },
        ]} />
      </Panel>
      <Panel title="Prevention recommendations" flush>
        <Table rows={e.preventive_controls} rowKey={(c) => c.rule_id} empty="No prevention rules reported." columns={[
          { key: 'rule_id', label: 'Rule' }, { key: 'stage', label: 'Stage', render: (c) => human(c.stage) }, { key: 'definition', label: 'Control' },
          { key: 'action_on_failure', label: 'On failure', render: (c) => human(c.action_on_failure) }, { key: 'rationale', label: 'Why' },
        ]} />
      </Panel>
    </>
  );
}
