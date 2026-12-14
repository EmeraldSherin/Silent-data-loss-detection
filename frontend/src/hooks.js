import { useEffect, useState } from 'react';

/** Runs an async loader whenever `key` changes. Ignores stale responses and keeps the previous result while reloading. */
export function useAsync(load, key) {
  const [res, setRes] = useState({ key: null, data: null, error: null });
  useEffect(() => {
    let live = true;
    load()
      .then((data) => live && setRes({ key, data, error: null }))
      .catch((error) => live && setRes({ key, data: null, error }));
    return () => { live = false; };
  }, [key]); // eslint-disable-line
  return { data: res.data, error: res.error, loading: res.key !== key };
}

const missing = (v) => v === null || v === undefined || v === '' || Number.isNaN(Number(v));
export const fmtInt = (v) => (missing(v) ? '—' : Number(v).toLocaleString('en-US'));
export const fmtNum = (v, d = 2) => (missing(v) ? '—' : Number(v).toFixed(d));
export const fmtPct = (v, d = 2) => (missing(v) ? '—' : `${Number(v).toFixed(d)}%`);
export const fmtDateTime = (iso) => {
  const d = iso ? new Date(iso) : null;
  return d && !Number.isNaN(d.getTime()) ? d.toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'short' }) : '—';
};

// One vocabulary for every backend status/severity/confidence string.
const TONE = {
  HEALTHY: 'ok', NORMAL: 'ok', COMPLETED: 'ok', PASSED: 'ok', CONFIGURED: 'ok', RESOLVED: 'ok', VERIFIED: 'ok', CONFIRMED: 'ok',
  LOW: 'info', INFO: 'info', PROBABLE: 'info',
  MEDIUM: 'warn', DEGRADED: 'warn', COMPLETED_WITH_DISCREPANCIES: 'warn', VERIFIED_WITH_DISCREPANCIES: 'warn',
  WARNING: 'warn', OPEN: 'warn', ACTIVE: 'warn', SIGNIFICANT_DRIFT: 'warn', POSSIBLE: 'warn',
  HIGH: 'bad', FAILED: 'bad', FAIL: 'bad', ERROR: 'bad',
  CRITICAL: 'crit', ALREADY_BREACHED: 'crit', STABLE_HEALTHY: 'ok', FORECASTED: 'info', PASS: 'ok', POSSIBLE_BREACH_WITHIN_HORIZON: 'warn', NOT_EXPECTED_WITHIN_HORIZON: 'ok',
};
export const toneOf = (v) => TONE[String(v ?? '').toUpperCase()] || 'neutral';
