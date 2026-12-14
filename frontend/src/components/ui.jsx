import { useEffect } from 'react';
import { X } from 'lucide-react';
import { toneOf } from '../hooks.js';

export function PageHeader({ title, description, actions }) {
  return (
    <header className="page-header">
      <div>
        <h1>{title}</h1>
        {description && <p>{description}</p>}
      </div>
      {actions && <div className="page-actions">{actions}</div>}
    </header>
  );
}

export function Panel({ title, subtitle, actions, flush, children }) {
  return (
    <section className="panel">
      {(title || actions) && (
        <div className="panel-head">
          <div>
            <h2>{title}</h2>
            {subtitle && <p>{subtitle}</p>}
          </div>
          {actions}
        </div>
      )}
      <div className={flush ? 'panel-body flush' : 'panel-body'}>{children}</div>
    </section>
  );
}

export function Kpi({ label, value, hint, tone = 'neutral' }) {
  return (
    <div className={`kpi kpi-${tone}`}>
      <span className="kpi-label">{label}</span>
      <span className="kpi-value">{value}</span>
      {hint && <span className="kpi-hint">{hint}</span>}
    </div>
  );
}

export function Pill({ value, tone, children }) {
  return <span className={`pill pill-${tone || toneOf(value)}`}>{children ?? String(value ?? '—').replaceAll('_', ' ')}</span>;
}

/** kind: loading | error | empty | na ("na" = the backend does not provide this data). */
export function Notice({ kind = 'empty', title, children }) {
  const defaults = { loading: 'Loading…', error: 'Something went wrong', empty: 'Nothing to show', na: 'Not provided by the backend' };
  return (
    <div className={`notice notice-${kind}`} role={kind === 'error' ? 'alert' : 'status'}>
      {kind === 'loading' && <span className="spinner" aria-hidden="true" />}
      <div>
        <strong>{title || defaults[kind]}</strong>
        {children && <p>{children}</p>}
      </div>
    </div>
  );
}

/** Renders loading and error states for a useAsync result, otherwise calls children(data). */
export function Async({ state, children }) {
  if (state.loading) return <Notice kind="loading" />;
  if (state.error) return <Notice kind="error">{state.error.message}</Notice>;
  return children(state.data);
}

export function Table({ columns, rows, rowKey, onRowClick, selectedKey, empty = 'No rows to show.' }) {
  if (!rows || rows.length === 0) return <Notice kind="empty" title={empty} />;
  const cls = (c) => (c.align === 'right' ? 'num' : undefined);
  return (
    <div className="table-wrap">
      <table className="table">
        <thead>
          <tr>{columns.map((c) => <th key={c.key} className={cls(c)}>{c.label}</th>)}</tr>
        </thead>
        <tbody>
          {rows.map((r) => {
            const k = rowKey(r);
            return (
              <tr
                key={k}
                className={[onRowClick ? 'clickable' : '', k === selectedKey ? 'selected' : ''].join(' ').trim() || undefined}
                onClick={onRowClick ? () => onRowClick(r) : undefined}
                onKeyDown={onRowClick ? (e) => { if (e.key === 'Enter') onRowClick(r); } : undefined}
                tabIndex={onRowClick ? 0 : undefined}
              >
                {columns.map((c) => <td key={c.key} className={cls(c)}>{c.render ? c.render(r) : (r[c.key] ?? '—')}</td>)}
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

export function Facts({ items }) {
  return <dl className="facts">{items.map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v ?? '—'}</dd></div>)}</dl>;
}

/** Right-hand detail panel. Closes on Escape or scrim click. */
export function Drawer({ open, onClose, title, subtitle, children }) {
  useEffect(() => {
    if (!open) return undefined;
    const h = (e) => { if (e.key === 'Escape') onClose(); };
    window.addEventListener('keydown', h);
    return () => window.removeEventListener('keydown', h);
  }, [open, onClose]);
  if (!open) return null;
  return (
    <>
      <div className="drawer-scrim" onClick={onClose} />
      <aside className="drawer" role="dialog" aria-modal="true" aria-label={title}>
        <div className="drawer-head">
          <div><h2>{title}</h2>{subtitle && <p>{subtitle}</p>}</div>
          <button type="button" className="icon-btn" aria-label="Close incident details" onClick={onClose}><X size={18} /></button>
        </div>
        <div className="drawer-body">{children}</div>
      </aside>
    </>
  );
}
