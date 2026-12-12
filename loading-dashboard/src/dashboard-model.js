const numberOrNull = (value) => {
  if (value === null || value === undefined || value === '') return null;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : null;
};

const text = (value) => String(value ?? '').trim();
const upper = (value) => text(value).toUpperCase();

export function buildDashboardModel(data = {}, now = new Date()) {
  const run = data?.data_run ?? null;
  const profit = run ? data?.estimated_profit ?? null : null;
  const totals = run ? data?.expense_totals ?? null : null;
  const batchExpenses = totals ? numberOrNull(totals.batch_expenses) : null;
  const generalExpenses = totals ? numberOrNull(totals.general_farm_expenses) : null;
  const totalFarmExpenses = batchExpenses !== null && generalExpenses !== null
    ? batchExpenses + generalExpenses
    : null;
  const storedExpenses = numberOrNull(profit?.total_recorded_expenses);
  const declaredExpenseTotal = numberOrNull(totals?.total_expenses);
  const report = data?.market_price_report ?? null;
  const expiryText = report?.expires_at;
  const expiry = expiryText ? new Date(expiryText) : null;
  const cacheStatus = upper(report?.price_cache_status || profit?.market_price_cache_status);
  const expired = (expiry && Number.isFinite(expiry.getTime()) && expiry < now) || cacheStatus === 'EXPIRED';
  const freshness = expired ? 'EXPIRED'
    : cacheStatus === 'ACTIVE' || (expiry && expiry >= now) ? 'ACTIVE'
      : 'UNKNOWN';
  const synthetic = report?.is_synthetic === true || report?.source_record?.is_synthetic === true
    || /synthetic|test only/i.test(`${report?.price_classification ?? ''} ${report?.summary ?? ''} ${profit?.market_price_classification ?? ''}`);
  const approval = upper(profit?.approval_status || run?.financial_approval_status);
  const publication = upper(run?.publication_status || profit?.publication_status);
  const provisional = Boolean(run) && (approval !== 'APPROVED' || publication !== 'APPROVED');
  const warnings = [];
  const addWarning = (code, title, detail) => warnings.push({ code, title, detail });

  if (provisional) addWarning('FINANCIAL_REVIEW', 'Provisional estimates — review required', `Financial approval: ${approval || 'UNKNOWN'}; publication: ${publication || 'UNKNOWN'}. Do not treat estimates as verified or realized profit.`);
  if (expired) addWarning('MARKET_PRICE_EXPIRED', 'Market price expired', `The selected market-price record expired${expiryText ? ` at ${expiryText}` : ''}; estimates require review.`);
  if (synthetic) addWarning('MARKET_PRICE_SYNTHETIC', 'Synthetic market-price data', 'The selected price record is marked synthetic/test-only; it is not a live market quote.');
  if (profit && upper(profit.financial_context_validation_status) !== 'VERIFIED') addWarning('FINANCIAL_CONTEXT_UNVERIFIED', 'Financial context is unverified', text(profit.financial_context_validation_status) || 'No verified financial context is recorded.');
  if (profit && upper(profit.expense_coverage_status) !== 'VERIFIED_COMPLETE_FOR_REPORTING_PERIOD') addWarning('EXPENSE_COVERAGE_INCOMPLETE', 'Expense reporting coverage is incomplete', text(profit.expense_coverage_status) || 'Coverage status is unavailable.');
  const expectedExpense = storedExpenses ?? declaredExpenseTotal;
  if (totalFarmExpenses !== null && expectedExpense !== null && Math.abs(totalFarmExpenses - expectedExpense) > 0.005) {
    addWarning('EXPENSE_TOTAL_MISMATCH', 'Expense totals do not reconcile', `Batch and general expense rows total ${totalFarmExpenses}; stored financial estimate records ${expectedExpense}.`);
  }
  if (totalFarmExpenses !== null && declaredExpenseTotal !== null && Math.abs(totalFarmExpenses - declaredExpenseTotal) > 0.005) {
    if (!warnings.some((item) => item.code === 'EXPENSE_TOTAL_MISMATCH')) {
      addWarning('EXPENSE_TOTAL_MISMATCH', 'Expense totals do not reconcile', 'The combined batch and general-farm totals differ from the stored expense total.');
    }
  }

  const status = text(data?.database_status).toLowerCase();
  const connectionLabel = status === 'ready' ? 'SUPABASE API CONNECTED'
    : status === 'not_configured' ? 'SUPABASE API NOT CONFIGURED'
      : status === 'loading' ? 'CONNECTING TO SUPABASE API'
        : 'SUPABASE API UNAVAILABLE';
  const activeBatchSummary = Array.isArray(data?.batch_revenue_summary)
    && data.batch_revenue_summary.every((row) => upper(row.batch_status) === 'ACTIVE'
      && numberOrNull(row.active_pig_count) !== null)
    ? {
      activeBatchCount: data.batch_revenue_summary.length,
      activePigCount: data.batch_revenue_summary.reduce((sum, row) => sum + numberOrNull(row.active_pig_count), 0),
    }
    : null;

  return {
    hasRun: Boolean(run),
    connectionLabel,
    warnings,
    financial: {
      currency: profit?.currency ?? null,
      batchExpenses,
      generalFarmExpenses: generalExpenses,
      totalFarmExpenses,
      estimatedRevenueMin: numberOrNull(profit?.total_estimated_revenue_min),
      estimatedRevenueMax: numberOrNull(profit?.total_estimated_revenue_max),
      estimatedProfitMin: numberOrNull(profit?.estimated_profit_min),
      estimatedProfitMax: numberOrNull(profit?.estimated_profit_max),
      profitMarginMin: numberOrNull(profit?.profit_margin_min_percent),
      profitMarginMax: numberOrNull(profit?.profit_margin_max_percent),
      provisional,
      approvalStatus: approval || 'UNKNOWN',
      publicationStatus: publication || 'UNKNOWN',
    },
    farm: {
      activeBatchCount: run ? numberOrNull(data?.farm_overview?.active_batch_count) ?? activeBatchSummary?.activeBatchCount ?? null : null,
      activePigCount: run ? numberOrNull(data?.farm_overview?.active_pig_count) ?? activeBatchSummary?.activePigCount ?? null : null,
      eligibleBatchCount: run ? numberOrNull(data?.farm_overview?.eligible_batch_count ?? profit?.eligible_batch_count) : null,
      ineligibleBatchCount: run ? numberOrNull(data?.farm_overview?.ineligible_batch_count ?? profit?.ineligible_batch_count) : null,
      marketPriceMin: numberOrNull(report?.price_min ?? profit?.market_price_min_per_kg),
      marketPriceMax: numberOrNull(report?.price_max ?? profit?.market_price_max_per_kg),
      marketPriceUnit: report?.price_unit ?? profit?.market_price_unit ?? null,
      marketPriceStatus: report?.status ?? profit?.market_price_status ?? 'UNKNOWN',
      marketPriceFreshness: freshness,
      marketPriceVerified: Boolean(report)
        && upper(report.status) === 'SUCCESS'
        && upper(report.price_classification) === 'LIVEWEIGHT_HOG'
        && upper(report.confidence) === 'HIGH'
        && !synthetic,
      marketPriceExpiresAt: expiryText ?? null,
    },
    batchRevenue: (Array.isArray(data?.batch_revenue_summary) ? data.batch_revenue_summary : []).map((row) => ({
      ...row,
      estimatedRevenueMin: numberOrNull(row.estimated_revenue_min),
      estimatedRevenueMax: numberOrNull(row.estimated_revenue_max),
    })),
    expenseDistribution: Array.isArray(data?.expense_summary) ? data.expense_summary : [],
  };
}

export { numberOrNull };
