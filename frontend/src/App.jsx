import { useMemo, useState } from 'react';
import { Navigate, Route, Routes } from 'react-router-dom';
import api from './api.js';
import { SOURCES } from './sources.js';
import { SourceContext } from './sourceContext.js';
import { useAsync } from './hooks.js';
import { DatasetContext } from './datasetContext.js';
import Shell from './components/Shell.jsx';
import PipelineHealth from './pages/PipelineHealth.jsx';
import FailureInvestigation from './pages/FailureInvestigation.jsx';
import ReliabilityForecast from './pages/ReliabilityForecast.jsx';
import ImpactAnalysis from './pages/ImpactAnalysis.jsx';

const store = (k, v) => {
  try {
    if (v === undefined) return localStorage.getItem(k) || '';
    localStorage.setItem(k, v);
  } catch {
    /* storage unavailable */
  }
  return '';
};

function Workspace() {
  const ds = useAsync(api.datasets, 'datasets');
  const [chosen, setChosen] = useState(() => store('govdata.dataset') || 'ALL');
  const [selectedRunId, setSelectedRunId] = useState('ALL');

  const isAll = chosen === 'ALL';
  const dsParam = isAll ? undefined : chosen;
  const runsState = useAsync(() => api.runs(dsParam), `runs-${chosen}`);

  const value = useMemo(() => {
    const datasets = ds.data?.datasets ?? [];
    // Keep `dataset` and `name` pointing to a valid canonical dataset so ImpactAnalysis always has a fallback dataset.
    const dataset = datasets.find((d) => d.dataset_name === chosen) || datasets[0] || null;
    const rawRuns = Array.isArray(runsState.data) ? runsState.data : [];
    const runs = [...rawRuns].sort((a, b) => new Date(b.start_time) - new Date(a.start_time));
    const matchedRun = selectedRunId !== 'ALL' ? runs.find((r) => r.run_id === selectedRunId) : null;
    const isAllRuns = !matchedRun;
    const selectedRun = matchedRun || runs[0] || null;

    const select = (n) => {
      setChosen(n);
      setSelectedRunId('ALL');
      store('govdata.dataset', n);
    };
    return {
      datasets,
      dataset,
      name: dataset?.dataset_name ?? null,
      selectedFilter: isAll ? 'ALL' : (dataset?.dataset_name ?? 'ALL'),
      isAll,
      loading: ds.loading,
      error: ds.error,
      select,
      runs,
      runsLoading: runsState.loading,
      runsError: runsState.error,
      selectedRunId: matchedRun ? matchedRun.run_id : 'ALL',
      isAllRuns,
      selectedRun,
      selectRun: (id) => setSelectedRunId(id || 'ALL'),
    };
  }, [ds.data, ds.loading, ds.error, chosen, isAll, runsState.data, runsState.loading, runsState.error, selectedRunId]);

  return (
    <DatasetContext.Provider value={value}>
      <Routes>
        <Route element={<Shell />}>
          <Route index element={<PipelineHealth />} />
          <Route path="failure-investigation" element={<FailureInvestigation />} />
          <Route path="reliability-forecast" element={<ReliabilityForecast />} />
          <Route path="impact-analysis" element={<ImpactAnalysis />} />
          <Route path="*" element={<Navigate to="/" replace />} />
        </Route>
      </Routes>
    </DatasetContext.Provider>
  );
}

export default function App() {
  const [sourceId, setSourceId] = useState(() => store('govdata.source') || 'experiment');
  const source = SOURCES.find((s) => s.id === sourceId) || SOURCES[0];
  api.setBase(source.baseUrl);
  const value = useMemo(
    () => ({
      sources: SOURCES,
      source,
      select: (id) => {
        setSourceId(id);
        store('govdata.source', id);
      },
    }),
    [source],
  );
  return (
    <SourceContext.Provider value={value}>
      <Workspace key={source.id} />
    </SourceContext.Provider>
  );
}
