import { useCallback, useEffect, useMemo, useState } from 'react';
import './data-dashboard.css';

const REFRESH_MS = 15_000;
const EMPTY = {
  database_status: 'loading', message: '', latest_load: null, data_run: null, load_runs: [],
  expense_summary: [], farm_expense_summary: [], feed_summary: [], recent_expenses: [],
  expenses_total_count: null, recent_expenses_limit: 100, batch_revenue_summary: [], estimated_profit: null,
};

function numberOrNull(value) {
  if (value === null || value === undefined || value === '') return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}

function formatNumber(value) {
  const number = numberOrNull(value);
  return number === null ? 'Unavailable' : new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 }).format(number);
}

function formatMoney(value, currency) {
  const number = numberOrNull(value);
  if (number === null) return 'Unavailable';
  const code = String(currency || '').trim().toUpperCase();
  if (/^[A-Z]{3}$/.test(code)) {
    try { return new Intl.NumberFormat(undefined, { style: 'currency', currency: code }).format(number); } catch { /* use explicit numeric fallback */ }
  }
  return new Intl.NumberFormat(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 }).format(number);
}

function formatRange(minimum, maximum, currency) {
  if (numberOrNull(minimum) === null && numberOrNull(maximum) === null) return 'Unavailable';
  return `${formatMoney(minimum, currency)} – ${formatMoney(maximum, currency)}`;
}

function formatDate(value) {
  if (!value) return '—';
  const text = String(value);
  const dateOnly = /^\d{4}-\d{2}-\d{2}$/.test(text);
  const date = new Date(dateOnly ? `${text}T12:00:00` : text);
  if (Number.isNaN(date.getTime())) return text;
  return new Intl.DateTimeFormat(undefined, dateOnly ? { dateStyle: 'medium' } : { dateStyle: 'medium', timeStyle: 'short' }).format(date);
}

function sumField(rows, field) {
  if (!Array.isArray(rows)) return null;
  let total = 0;
  for (const row of rows) {
    const value = numberOrNull(row[field]);
    if (value === null) return null;
    total += value;
  }
  return total;
}

function totalRows(counts) {
  if (!counts || typeof counts !== 'object') return null;
  const values = Object.values(counts).map(numberOrNull);
  if (!values.length || values.some((value) => value === null)) return null;
  return values.reduce((sum, value) => sum + value, 0);
}

function Badge({ value }) {
  const status = String(value || 'UNKNOWN').toUpperCase();
  const kind = ['SUCCESS', 'PASS', 'APPROVED', 'READY'].includes(status)
    ? 'positive'
    : ['FAILED', 'FAIL', 'ERROR', 'BLOCKED'].includes(status)
      ? 'negative'
      : 'caution';
  return <span className={`data-badge ${kind}`}><i />{status.replaceAll('_', ' ')}</span>;
}

function Metric({ label, value, note, accent = 'mint' }) {
  return <article className={`data-metric ${accent}`}><span>{label}</span><strong>{value}</strong><small>{note}</small></article>;
}

function SectionTitle({ eyebrow, title, detail }) {
  return <div className="data-section-title"><div><span>{eyebrow}</span><h2>{title}</h2></div>{detail && <small>{detail}</small>}</div>;
}

function EmptyTable({ columns, message }) {
  return <tr><td className="data-empty" colSpan={columns}>{message}</td></tr>;
}

export default function DataDashboard() {
  const [data, setData] = useState(EMPTY);
  const [loading, setLoading] = useState(true);
  const [requestError, setRequestError] = useState('');
  const [lastUpdated, setLastUpdated] = useState(null);

  const refresh = useCallback(async (quiet = false) => {
    if (!quiet) setLoading(true);
    try {
      const response = await fetch('/api/loading/data', { headers: { Accept: 'application/json' }, cache: 'no-store' });
      if (!response.ok) throw new Error(`Dashboard API returned HTTP ${response.status}`);
      const payload = await response.json();
      setData({ ...EMPTY, ...payload });
      setRequestError('');
      setLastUpdated(new Date());
    } catch (error) {
      setRequestError(error instanceof Error ? error.message : 'Could not load dashboard data');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    refresh();
    const timer = window.setInterval(() => refresh(true), REFRESH_MS);
    return () => window.clearInterval(timer);
  }, [refresh]);

  const ready = data.database_status === 'ready';
  const dataRun = data.data_run;
  const profit = data.estimated_profit;
  const currency = profit?.currency;
  const batchExpenseTotal = dataRun ? sumField(data.expense_summary, 'total_expense') : null;
  const farmExpenseTotal = dataRun ? sumField(data.farm_expense_summary, 'total_expense') : null;
  const insertedRows = totalRows(dataRun?.records_inserted);
  const receivedRows = totalRows(dataRun?.records_received);
  const expenses = useMemo(() => data.recent_expenses || [], [data.recent_expenses]);

  return (
    <main className="data-app">
      <div className="data-glow" />
      <header className="data-topbar">
        <a className="data-brand" href="#overview" aria-label="PrePApig pipeline dashboard">
          <span className="data-logo">P<span>.</span></span>
          <span><b>PREPAPIG</b><small>PIPELINE DATA</small></span>
        </a>
        <div className="data-top-actions">
          <span className="connection-state"><i className={ready ? 'connected' : ''} />{ready ? 'LOCAL DATABASE' : 'DATABASE NOT CONNECTED'}</span>
          <button className="data-refresh" type="button" onClick={() => refresh()} disabled={loading}>
            <span aria-hidden="true">↻</span>{loading ? 'Refreshing' : 'Refresh'}
          </button>
        </div>
      </header>

      <section className="data-hero" id="overview">
        <div>
          <p className="data-kicker">EXTRACTION → TRANSFORMATION → LOADING</p>
          <h1>Farm data overview</h1>
          <p className="data-subtitle">Explore the summaries and records from the latest successfully loaded pipeline run.</p>
        </div>
        <div className="updated-time"><i />{lastUpdated ? `Updated ${formatDate(lastUpdated)}` : 'Waiting for local data'}<span>·</span>15s refresh</div>
      </section>

      {requestError && <div className="data-alert error" role="alert"><b>Dashboard request failed</b><span>{requestError}</span><button onClick={() => refresh()} type="button">Retry</button></div>}
      {!requestError && !ready && <div className={`data-alert ${data.database_status === 'blocked' ? 'error' : 'info'}`} role="status">
        <b>{data.database_status === 'blocked' ? 'Remote database blocked' : data.database_status === 'not_configured' ? 'Local database not configured' : data.database_status === 'loading' ? 'Connecting to the local data source' : 'Loaded data unavailable'}</b>
        <span>{data.message || (loading ? 'Reading local database…' : 'The dashboard will not substitute zeros or sample records for missing data.')}</span>
      </div>}
      {data.latest_load?.status === 'FAILED' && <div className="data-alert error" role="status"><b>Latest load attempt failed</b><span>{data.latest_load.error_message || data.latest_load.error_code || 'See the loader audit for details.'}</span></div>}

      <section className="data-metrics" aria-label="Latest loaded data metrics">
        <Metric label="Batch expenses" value={dataRun ? formatMoney(batchExpenseTotal, currency) : 'Unavailable'} note="From expense summary · batch scope" />
        <Metric label="Farm expenses" value={dataRun ? formatMoney(farmExpenseTotal, currency) : 'Unavailable'} note="Kept separate from batch costs" accent="amber" />
        <Metric label="Expense records" value={dataRun ? formatNumber(data.expenses_total_count) : 'Unavailable'} note="Loaded expense rows in this run" accent="blue" />
        <Metric label="Rows inserted" value={dataRun ? formatNumber(insertedRows) : 'Unavailable'} note="Across all loaded tables" accent="violet" />
      </section>

      <section className="run-strip" aria-label="Latest successful pipeline run">
        <div className="run-strip-title"><span className="run-strip-icon">↻</span><div><small>LATEST SUCCESSFUL LOAD</small><b>{dataRun?.pipeline_run_id || (ready ? 'No successful load recorded' : 'Waiting for local data')}</b></div></div>
        <div className="run-strip-item"><small>Transformation run</small><code>{dataRun?.transformation_run_id || '—'}</code></div>
        <div className="run-strip-item"><small>Records received → inserted</small><b>{dataRun ? `${formatNumber(receivedRows)} → ${formatNumber(insertedRows)}` : 'Unavailable'}</b></div>
        <div className="run-strip-item"><small>Publication</small><Badge value={dataRun?.publication_status || 'UNKNOWN'} /></div>
        <div className="run-strip-item"><small>Loaded at</small><b>{formatDate(dataRun?.loaded_at)}</b></div>
      </section>

      <section className="data-panel">
        <SectionTitle eyebrow="LOADED TABLE · expense_summary" title="Expense summary by batch" detail={dataRun ? `${data.expense_summary.length} batches · ${currency || 'currency not verified'}` : 'No loaded run'} />
        <div className="data-table-wrap"><table className="data-table">
          <thead><tr><th>Batch</th><th>Batch ID</th><th>Reporting window</th><th className="align-right">Total expense</th></tr></thead>
          <tbody>{data.expense_summary.length ? data.expense_summary.map((row) => <tr key={`${row.batch_id}-${row.window_start}`}><td className="primary-cell">{row.batch_code || 'Batch code unavailable'}</td><td><code>{row.batch_id || '—'}</code></td><td>{formatDate(row.window_start)} – {formatDate(row.window_end)}</td><td className="align-right money-cell">{formatMoney(row.total_expense, currency)}</td></tr>) : <EmptyTable columns={4} message={ready && dataRun ? 'No batch expense summary rows were recorded for this run.' : 'Connect the local database to view loaded expense summaries.'} />}</tbody>
        </table></div>
      </section>

      <section className="data-two-column">
        <article className="data-panel">
          <SectionTitle eyebrow="LOADED TABLE · farm_expense_summary" title="Farm-level expenses" detail="Not assigned to a batch" />
          <div className="data-table-wrap"><table className="data-table">
            <thead><tr><th>Expense type</th><th>Records</th><th className="align-right">Total</th></tr></thead>
            <tbody>{data.farm_expense_summary.length ? data.farm_expense_summary.map((row) => <tr key={row.expense_type}><td className="primary-cell">{row.expense_type}</td><td>{formatNumber(row.record_count)}</td><td className="align-right money-cell">{formatMoney(row.total_expense, currency)}</td></tr>) : <EmptyTable columns={3} message={ready && dataRun ? 'No farm-level expense summary rows for this run.' : 'Loaded data unavailable until the local database is connected.'} />}</tbody>
          </table></div>
        </article>
        <article className="data-panel">
          <SectionTitle eyebrow="LOADED TABLE · feed_summary" title="Feed summary" detail={`${data.feed_summary.length} batches`} />
          <div className="data-table-wrap"><table className="data-table">
            <thead><tr><th>Batch</th><th className="align-right">Feed (kg)</th><th>Window</th></tr></thead>
            <tbody>{data.feed_summary.length ? data.feed_summary.map((row) => <tr key={`${row.batch_id}-${row.window_start}`}><td className="primary-cell">{row.batch_code || row.batch_id || '—'}</td><td className="align-right money-cell">{formatNumber(row.total_feed_kg)}</td><td>{formatDate(row.window_start)} – {formatDate(row.window_end)}</td></tr>) : <EmptyTable columns={3} message={ready && dataRun ? 'No feed summary rows for this run.' : 'Loaded data unavailable until the local database is connected.'} />}</tbody>
          </table></div>
        </article>
      </section>

      <section className="data-panel">
        <SectionTitle eyebrow="LOADED TABLE · expenses" title="Recent expense records" detail={`Showing ${Math.min(expenses.length, data.recent_expenses_limit)} of ${data.expenses_total_count ?? '—'} rows · maximum ${data.recent_expenses_limit}`} />
        <div className="data-table-wrap"><table className="data-table">
          <thead><tr><th>Date</th><th>Category</th><th>Batch</th><th>Description</th><th className="align-right">Amount</th></tr></thead>
          <tbody>{expenses.length ? expenses.map((row) => <tr key={row.id}><td>{formatDate(row.expense_date)}</td><td className="primary-cell">{row.expense_type || '—'}</td><td>{row.batch_code || 'Farm-level'}</td><td className="description-cell">{row.description || '—'}</td><td className="align-right money-cell">{formatMoney(row.amount, currency)}</td></tr>) : <EmptyTable columns={5} message={ready && dataRun ? 'No expense rows were recorded for this run.' : 'Loaded data unavailable until the local database is connected.'} />}</tbody>
        </table></div>
      </section>

      <section className="data-two-column profit-section">
        <article className="data-panel">
          <SectionTitle eyebrow="LOADED TABLE · batch_revenue_summary" title="Batch revenue estimates" detail="Reference-price estimates, not recorded sales" />
          <div className="data-table-wrap"><table className="data-table">
            <thead><tr><th>Batch</th><th>Estimate status</th><th className="align-right">Revenue range</th></tr></thead>
            <tbody>{data.batch_revenue_summary.length ? data.batch_revenue_summary.map((row) => <tr key={row.batch_id}><td><span className="primary-cell">{row.batch_code || row.batch_id}</span><small className="cell-sub">{formatNumber(row.total_batch_weight_kg)} kg · {row.market_price_unit || 'unit unavailable'}</small></td><td><Badge value={row.estimate_status} /></td><td className="align-right money-cell">{formatRange(row.estimated_revenue_min, row.estimated_revenue_max, currency)}</td></tr>) : <EmptyTable columns={3} message={ready && dataRun ? 'No batch revenue estimates for this run.' : 'Loaded data unavailable until the local database is connected.'} />}</tbody>
          </table></div>
        </article>
        <article className="data-panel profit-card">
          <SectionTitle eyebrow="LOADED TABLE · estimated_profit" title="Estimated profit" detail={profit?.currency || 'Currency unavailable'} />
          {profit ? <>
            <div className="profit-status"><Badge value={profit.approval_status} /><span>{profit.estimation_status || 'Estimation status unavailable'}</span></div>
            <div className="profit-range">{formatRange(profit.estimated_profit_min, profit.estimated_profit_max, currency)}</div>
            <div className="profit-components">
              <div><span>Estimated revenue</span><b>{formatRange(profit.total_estimated_revenue_min, profit.total_estimated_revenue_max, currency)}</b></div>
              <div><span>Recorded expenses</span><b>{formatMoney(profit.total_recorded_expenses, currency)}</b></div>
              <div><span>Expense coverage</span><b>{profit.expense_coverage_status || 'Unavailable'}</b></div>
              <div><span>Reporting period</span><b>{profit.reporting_period_start || '—'} – {profit.reporting_period_end || '—'}</b></div>
            </div>
            {String(profit.approval_status || '').toUpperCase() !== 'APPROVED' && <p className="hold-note">Held for review. Do not treat this estimate as approved profit.</p>}
          </> : <p className="data-unavailable">Profit estimate is unavailable for the latest successful load.</p>}
        </article>
      </section>

      <section className="data-panel load-history">
        <SectionTitle eyebrow="LOAD AUDIT" title="Recent load attempts" detail={`${data.load_runs.length} latest records`} />
        <div className="load-history-list">{data.load_runs.length ? data.load_runs.slice(0, 8).map((run) => <div className="load-history-row" key={run.load_run_id}>
          <div><b>{run.pipeline_run_id || run.load_run_id}</b><small>{run.transformation_run_id || 'Transformation ID unavailable'}</small></div>
          <Badge value={run.status} /><span>{formatDate(run.started_at)}</span><span>{formatNumber(totalRows(run.records_inserted))} rows</span>
        </div>) : <p className="data-unavailable">{ready ? 'No load attempts are recorded yet.' : 'Load history appears after the local database connects.'}</p>}</div>
      </section>

      <footer className="data-footer"><span>Read-only local dashboard · source: loaded pipeline tables</span><span>{dataRun ? `Pipeline ${dataRun.pipeline_run_id}` : 'No loaded data run'}</span></footer>
    </main>
  );
}
