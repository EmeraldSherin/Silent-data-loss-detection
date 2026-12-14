// Each source is one backend instance. A backend serves exactly one SQLite file (set by DATA_PIPELINE_DB_PATH).
export const SOURCES = [
  { id: 'production', label: 'Production runs', dbFile: 'destination_lakehouse.db', baseUrl: import.meta.env.VITE_API_BASE_URL || 'http://localhost:8000', canWrite: false },
  { id: 'experiment', label: 'Experiment runs', dbFile: 'experiment_lakehouse.db', baseUrl: import.meta.env.VITE_EXPERIMENT_API_URL || 'http://localhost:8002', canWrite: true },
];
