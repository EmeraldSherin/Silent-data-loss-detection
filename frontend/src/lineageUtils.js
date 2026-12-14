export const NODE_W = 176;
export const NODE_H = 30;
export const GAP_X = 64;
export const GAP_Y = 12;
export const isField = (t) => t === 'SOURCE_FIELD' || t === 'CANONICAL_FIELD';

/** Layers nodes left to right by longest path from the sources. Field nodes are optional. */
export function buildLayout(nodes, edges, showFields) {
  const vis = nodes.filter((n) => showFields || !isField(n.type));
  const ids = new Set(vis.map((n) => n.id));
  const es = edges.filter((e) => ids.has(e.source) && ids.has(e.target));
  const depth = Object.fromEntries(vis.map((n) => [n.id, 0]));
  for (let i = 0; i < vis.length; i += 1) {
    let changed = false;
    es.forEach((e) => { if (depth[e.target] < depth[e.source] + 1) { depth[e.target] = depth[e.source] + 1; changed = true; } });
    if (!changed) break;
  }
  const cols = {};
  vis.forEach((n) => { (cols[depth[n.id]] ||= []).push(n); });
  const maxDepth = Math.max(0, ...Object.keys(cols).map(Number));
  const maxRows = Math.max(1, ...Object.values(cols).map((c) => c.length));
  const pos = {};
  Object.entries(cols).forEach(([d, list]) => {
    const offset = ((maxRows - list.length) * (NODE_H + GAP_Y)) / 2;
    list.forEach((n, i) => { pos[n.id] = { x: 12 + Number(d) * (NODE_W + GAP_X), y: 12 + offset + i * (NODE_H + GAP_Y) }; });
  });
  return { nodes: vis, edges: es, pos, width: 24 + (maxDepth + 1) * (NODE_W + GAP_X) - GAP_X, height: 24 + maxRows * (NODE_H + GAP_Y) - GAP_Y };
}

/** All upstream (up) and downstream (down) node ids reachable from `id`. */
export function reach(id, edges) {
  const walk = (from, to) => {
    const seen = new Set();
    const stack = [id];
    while (stack.length) {
      const cur = stack.pop();
      edges.forEach((e) => { if (e[from] === cur && !seen.has(e[to])) { seen.add(e[to]); stack.push(e[to]); } });
    }
    return seen;
  };
  return { up: walk('target', 'source'), down: walk('source', 'target') };
}
