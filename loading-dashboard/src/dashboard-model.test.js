import assert from 'node:assert/strict';
import test from 'node:test';
import { buildDashboardModel } from './dashboard-model.js';

const readyData = (overrides = {}) => ({
  database_status: 'ready',
  data_run: { pipeline_run_id: 'run-1', publication_status: 'APPROVED', financial_approval_status: 'APPROVED' },
  expense_totals: { batch_expenses: '125.25', general_farm_expenses: '34.75', total_expenses: '160.00', record_count: 4 },
  farm_overview: { active_batch_count: 3, active_pig_count: 42, eligible_batch_count: 2, ineligible_batch_count: 1 },
  estimated_profit: {
    currency: 'PHP', approval_status: 'APPROVED', publication_status: 'APPROVED',
    estimated_profit_min: '40.00', estimated_profit_max: '60.00',
    total_estimated_revenue_min: '200.00', total_estimated_revenue_max: '220.00',
    total_recorded_expenses: '160.00', profit_margin_min_percent: '20.00', profit_margin_max_percent: '27.27',
    financial_context_validation_status: 'VERIFIED', expense_coverage_status: 'VERIFIED_COMPLETE_FOR_REPORTING_PERIOD',
    market_price_cache_status: 'ACTIVE', market_price_classification: 'liveweight_hog',
  },
  market_price_report: { status: 'success', price_min: '100.00', price_max: '110.00', price_unit: 'PHP/KG', expires_at: '2027-01-01T00:00:00Z' },
  batch_expense_distribution: [], batch_revenue_summary: [],
  ...overrides,
});

test('combines batch and general expenses once and preserves stored ranges', () => {
  const model = buildDashboardModel(readyData(), new Date('2026-12-12T00:00:00Z'));
  assert.equal(model.financial.batchExpenses, 125.25);
  assert.equal(model.financial.generalFarmExpenses, 34.75);
  assert.equal(model.financial.totalFarmExpenses, 160);
  assert.equal(model.financial.estimatedProfitMin, 40);
  assert.equal(model.financial.estimatedProfitMax, 60);
  assert.equal(model.financial.provisional, false);
});

test('keeps missing run metrics unavailable, not fabricated zeroes', () => {
  const model = buildDashboardModel({ database_status: 'ready', data_run: null }, new Date('2026-12-12T00:00:00Z'));
  assert.equal(model.financial.totalFarmExpenses, null);
  assert.equal(model.farm.activePigCount, null);
  assert.equal(model.connectionLabel, 'SUPABASE API CONNECTED');
});

test('represents an actual zero-expense run as zero', () => {
  const data = readyData({ expense_totals: { batch_expenses: '0', general_farm_expenses: '0', total_expenses: '0', record_count: 0 } });
  const model = buildDashboardModel(data, new Date('2026-12-12T00:00:00Z'));
  assert.equal(model.financial.totalFarmExpenses, 0);
});

test('preserves negative profit and warns when approval or publication is held', () => {
  const data = readyData({
    data_run: { pipeline_run_id: 'run-2', publication_status: 'HOLD', financial_approval_status: 'NOT_APPROVED' },
    estimated_profit: { ...readyData().estimated_profit, estimated_profit_min: '-40', estimated_profit_max: '-10', approval_status: 'NOT_APPROVED', publication_status: 'HOLD' },
  });
  const model = buildDashboardModel(data, new Date('2026-12-12T00:00:00Z'));
  assert.equal(model.financial.estimatedProfitMin, -40);
  assert.equal(model.financial.provisional, true);
  assert.ok(model.warnings.some((item) => item.code === 'FINANCIAL_REVIEW'));
});

test('warns for expired/synthetic prices, unverified context, incomplete expense coverage and mismatched totals', () => {
  const data = readyData({
    market_price_report: { status: 'success', price_min: '80', price_max: '90', price_unit: 'PHP/KG', expires_at: '2026-12-01T00:00:00Z', is_synthetic: true },
    estimated_profit: { ...readyData().estimated_profit, financial_context_validation_status: 'UNVERIFIED', expense_coverage_status: 'UNVERIFIED_REPORTING_PERIOD_NOT_IN_SOURCE_SCHEMA' },
    expense_totals: { batch_expenses: '100', general_farm_expenses: '20', total_expenses: '120', record_count: 3 },
  });
  const model = buildDashboardModel(data, new Date('2026-12-12T00:00:00Z'));
  for (const code of ['MARKET_PRICE_EXPIRED', 'MARKET_PRICE_SYNTHETIC', 'FINANCIAL_CONTEXT_UNVERIFIED', 'EXPENSE_COVERAGE_INCOMPLETE', 'EXPENSE_TOTAL_MISMATCH']) {
    assert.ok(model.warnings.some((item) => item.code === code), `missing ${code}`);
  }
});

test('reports disconnected API state accurately', () => {
  assert.equal(buildDashboardModel({ database_status: 'unavailable' }).connectionLabel, 'SUPABASE API UNAVAILABLE');
});

test('derives active farm counts from stored batch-revenue rows when RPC overview fields are absent', () => {
  const model = buildDashboardModel(readyData({
    farm_overview: { eligible_batch_count: 1, ineligible_batch_count: 1 },
    batch_revenue_summary: [
      { batch_id: 'b1', batch_status: 'Active', active_pig_count: '6' },
      { batch_id: 'b2', batch_status: 'ACTIVE', active_pig_count: 7 },
    ],
  }), new Date('2026-12-12T00:00:00Z'));
  assert.equal(model.farm.activeBatchCount, 2);
  assert.equal(model.farm.activePigCount, 13);
});

test('exposes stored farm counts, revenue standing value, and market verification', () => {
  const model = buildDashboardModel(readyData({
    farm_overview: { active_batch_count: 3, active_pig_count: 42, eligible_batch_count: 2, ineligible_batch_count: 1 },
    market_price_report: { status: 'SUCCESS', price_min: '100', price_max: '110', price_unit: 'PHP/KG', confidence: 'HIGH', price_classification: 'LIVEWEIGHT_HOG', expires_at: '2027-01-01T00:00:00Z' },
    batch_revenue_summary: [{ batch_id: 'b1', batch_code: 'B-1', estimated_revenue_min: '100', estimated_revenue_max: '110', estimate_status: 'ELIGIBLE' }],
  }), new Date('2026-12-12T00:00:00Z'));
  assert.equal(model.farm.activeBatchCount, 3);
  assert.equal(model.farm.activePigCount, 42);
  assert.equal(model.farm.eligibleBatchCount, 2);
  assert.equal(model.farm.ineligibleBatchCount, 1);
  assert.equal(model.farm.marketPriceVerified, true);
  assert.equal(model.farm.marketPriceFreshness, 'ACTIVE');
  assert.equal(model.batchRevenue.length, 1);
  assert.equal(model.batchRevenue[0].estimatedRevenueMin, 100);
});
