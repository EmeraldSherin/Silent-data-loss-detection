import { createContext, useContext } from 'react';

export const SourceContext = createContext(null);
/** { sources, source, select(id) } — source.canWrite gates actions that write to the database. */
export const useSource = () => useContext(SourceContext);
