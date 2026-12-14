import { useMemo } from 'react';
import { NODE_H, NODE_W, buildLayout, reach } from '../lineageUtils.js';

const short = (label) => label.replace(/^(Source|Raw|Canonical|Table|Consumer): /, '');
const trunc = (s, n = 25) => (s.length > n ? `${s.slice(0, n - 1)}…` : s);

/** Layered SVG lineage graph. Selecting a node highlights its upstream and downstream paths. */
export default function LineageGraph({ nodes, edges, impacts, selectedId, onSelect, showFields }) {
  const g = useMemo(() => buildLayout(nodes, edges, showFields), [nodes, edges, showFields]);
  const focus = useMemo(() => {
    if (!selectedId) return null;
    const r = reach(selectedId, g.edges);
    return new Set([selectedId, ...r.up, ...r.down]);
  }, [selectedId, g.edges]);
  const path = (e) => {
    const a = g.pos[e.source]; const b = g.pos[e.target];
    const x1 = a.x + NODE_W; const y1 = a.y + NODE_H / 2; const x2 = b.x; const y2 = b.y + NODE_H / 2; const mid = (x2 - x1) / 2;
    return `M${x1},${y1} C${x1 + mid},${y1} ${x2 - mid},${y2} ${x2},${y2}`;
  };
  return (
    <div className="graph-scroll">
      <svg width={g.width} height={g.height} role="group" aria-label="Data lineage graph">
        <defs><marker id="arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z" className="arrow" /></marker></defs>
        {g.edges.map((e) => (
          <path key={`${e.source}>${e.target}`} d={path(e)} markerEnd="url(#arrow)" className={`edge${focus ? (focus.has(e.source) && focus.has(e.target) ? ' edge-on' : ' edge-off') : ''}`} />
        ))}
        {g.nodes.map((n) => {
          const p = g.pos[n.id];
          const impact = impacts[n.id];
          const cls = ['gnode', `gnode-${n.type}`, impact && impact.impact_level !== 'NONE' ? 'impacted' : '', n.id === selectedId ? 'selected' : '', focus && !focus.has(n.id) ? 'dim' : ''].filter(Boolean).join(' ');
          return (
            <g key={n.id} className={cls} transform={`translate(${p.x},${p.y})`} tabIndex={0} role="button" aria-label={n.label} onClick={() => onSelect(n.id === selectedId ? null : n.id)} onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); onSelect(n.id === selectedId ? null : n.id); } }}>
              <title>{n.label}</title>
              <rect width={NODE_W} height={NODE_H} rx="5" />
              <text x="10" y={NODE_H / 2 + 4}>{trunc(short(n.label))}</text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}
