import { createContext, useContext } from 'react';

export const DatasetContext = createContext(null);
/** { datasets, dataset, name, loading, error, select(name) } — `name` is the canonical dataset name. */
export const useDataset = () => useContext(DatasetContext);
