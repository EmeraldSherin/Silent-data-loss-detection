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

const store = (k, v) => { try { if (v === undefined) return localStorage.getItem(k) || ''; localStorage.setItem(k, v); } catch { /* storage unavailable */ } return ''; };

function Workspace() {
  const ds = useAsync(api.datasets, 'datasets');
  const [chosen, setChosen] = useState(() => store('govdata.dataset'));
  const value = useMemo(() => {
    const datasets = ds.data?.datasets ?? [];
    const dataset = datasets.find((d) => d.dataset_name === chosen) || datasets[0] || null;
    const select = (n) => { setChosen(n); store('govdata.dataset', n); };
    return { datasets, dataset, name: dataset?.dataset_name ?? null, loading: ds.loading, error: ds.error, select };
  }, [ds.data, ds.loading, ds.error, chosen]);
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
  const [sourceId, setSourceId] = useState(() => store('govdata.source'));
  const source = SOURCES.find((s) => s.id === sourceId) || SOURCES[0];
  api.setBase(source.baseUrl); // idempotent; must happen before any child fetches
  const value = useMemo(() => ({ sources: SOURCES, source, select: (id) => { setSourceId(id); store('govdata.source', id); } }), [source]);
  // Re-mounting on source change clears every page's data so nothing from the other database lingers.
  return <SourceContext.Provider value={value}><Workspace key={source.id} /></SourceContext.Provider>;
}
