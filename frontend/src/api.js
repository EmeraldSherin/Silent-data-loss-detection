/** Central API client for the GovData Observability backend (FastAPI). The base URL follows the selected data source. */
const norm = (u) => { const r = String(u).replace(/\/+$/, ''); return r.endsWith('/api') ? r : `${r}/api`; };
let prefix = norm(import.meta.env.VITE_API_BASE_URL || 'http://localhost:8000');

async function request(path, options = {}) {
  const { headers, ...rest } = options;
  let res;
  try {
    res = await fetch(`${prefix}${path}`, { ...rest, headers: { Accept: 'application/json', ...headers } });
  } catch {
    throw new Error(`Cannot reach the API at ${prefix}. Check that the FastAPI backend is running.`);
  }
  const text = await res.text(); // read the body once
  let body = null;
  try { body = text ? JSON.parse(text) : null; } catch { body = null; }
  if (!res.ok) {
    const detail = body && (body.detail || body.message);
    const msg = typeof detail === 'string' ? detail : detail ? JSON.stringify(detail) : text.slice(0, 200);
    throw new Error(msg || `Server error ${res.status}`);
  }
  return body;
}

const qs = (params) => {
  const q = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => { if (v !== undefined && v !== null && v !== '') q.set(k, v); });
  const s = q.toString();
  return s ? `?${s}` : '';
};
const enc = encodeURIComponent;
const ds = (d) => qs({ dataset_name: d }); // dataset arguments are canonical names from /datasets; run endpoints use them as a mismatch guard

const api = {
  get baseUrl() { return prefix; },
  setBase(url) { prefix = norm(url); },
  health: () => request('/health'),
  datasets: () => request('/datasets'),

  overview: (d) => request(`/dashboard/overview${ds(d)}`),
  summary: (d) => request(`/summary${ds(d)}`),
  runs: (d) => request(`/runs${ds(d)}`),
  run: (id, d) => request(`/runs/${enc(id)}${ds(d)}`),
  stageBreakdown: (id, d) => request(`/runs/${enc(id)}/stage-breakdown${ds(d)}`),
  quarantine: (id, d) => request(`/runs/${enc(id)}/quarantine${ds(d)}`),
  qualityProfileLatest: (d) => request(`/quality-profiles/latest${ds(d)}`),
  qualityProfiles: (d, limit = 20) => request(`/quality-profiles${qs({ dataset_name: d, limit })}`),
  reconciliationBenchmarks: () => request('/reconciliation/benchmarks'),

  anomalies: ({ severity, datasetName, limit } = {}) => request(`/anomalies${qs({ severity, dataset_name: datasetName, limit })}`),
  anomaly: (id, d) => request(`/anomalies/${enc(id)}${ds(d)}`),
  anomalyEvidence: (id, d) => request(`/anomalies/${enc(id)}/evidence${ds(d)}`),
  severity: (d) => request(`/severity${ds(d)}`),
  rootCause: (runId, d) => request(`/runs/${enc(runId)}/root-cause${ds(d)}`),

  lineageGraph: (d) => request(`/lineage/graph${ds(d)}`),
  lineageImpact: (runId, d) => request(`/runs/${enc(runId)}/lineage-impact${ds(d)}`),
  traceAttribute: (attr, d) => request(`/lineage/trace/${enc(attr)}${ds(d)}`),

  forecasting: (d, horizon = 30) => request(`/forecasting${qs({ horizon, dataset_name: d })}`),
  forecastHistory: (d, limit = 50) => request(`/forecasting/history${qs({ dataset_name: d, limit })}`),
  /** WRITES one forecast snapshot to the connected database. */
  persistForecast: (d, horizon = 30) => request(`/forecasting/persist${qs({ dataset_name: d, horizon })}`, { method: 'POST' }),

  explanations: (d) => request(`/explanations${ds(d)}`),
  runExplanation: (runId, d) => request(`/runs/${enc(runId)}/explanation${ds(d)}`),
  prevention: (d) => request(`/prevention${ds(d)}`),
};

export default api;
