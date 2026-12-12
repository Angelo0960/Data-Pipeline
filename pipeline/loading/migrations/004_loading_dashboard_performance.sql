-- 004: read-only performance summary fields and paginated loaded records.
-- Apply after 003_pipeline_load_rpc.sql. No tables, columns, data, or processing rules change.
-- The existing public.pipeline_loading_dashboard() RPC is defined in 003_pipeline_load_rpc.sql.
-- Its response includes batch_expenses, general_farm_expenses, total_expenses, active_batch_count,
-- active_pig_count and market_price_report. Expense partitions use batch_id IS NOT NULL and
-- batch_id IS NULL against stored expense rows (never sum the two summaries over each other).
-- Selected market-price metadata exposes is_synthetic from source_record.
-- This API is read-only; no pg_advisory lock is needed for dashboard reads.

CREATE OR REPLACE FUNCTION public.pipeline_loading_dashboard_page(
    p_table_name text, p_page integer DEFAULT 1, p_page_size integer DEFAULT 25
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $function$
DECLARE
    v_table text := lower(btrim(COALESCE(p_table_name,'')));
    v_run_id text;
    v_total bigint;
    v_offset bigint;
    v_rows jsonb;
BEGIN
    IF COALESCE(auth.role(),'') <> 'service_role' THEN
        RAISE EXCEPTION 'Dashboard RPC requires service_role' USING ERRCODE='42501';
    END IF;
    IF v_table <> ALL(ARRAY['pig_batches','feed_records','vaccination_records','expenses',
        'market_price_reports','feed_summary','expense_summary','farm_expense_summary',
        'batch_revenue_summary','estimated_profit']) THEN
        RAISE EXCEPTION 'Dashboard table is not allowlisted' USING ERRCODE='22023';
    END IF;
    IF p_page IS NULL OR p_page < 1 OR p_page_size IS NULL OR p_page_size < 1 OR p_page_size > 100 THEN
        RAISE EXCEPTION 'Dashboard page arguments are invalid' USING ERRCODE='22023';
    END IF;
    v_offset := (p_page::bigint - 1) * p_page_size::bigint;
    SELECT pipeline_run_id INTO v_run_id FROM prepapig_etl.load_runs WHERE status='SUCCESS'
      ORDER BY ended_at DESC NULLS LAST, started_at DESC LIMIT 1;
    IF v_run_id IS NULL THEN
        RETURN jsonb_build_object('status','ready','table_name',v_table,'page',p_page,
          'page_size',p_page_size,'total_count',0,'rows','[]'::jsonb);
    END IF;
    EXECUTE format('SELECT count(*) FROM prepapig_etl.%I WHERE pipeline_run_id=$1',v_table)
      INTO v_total USING v_run_id;
    EXECUTE format('SELECT COALESCE(jsonb_agg(to_jsonb(q) - ''source_record''),''[]''::jsonb) FROM (
      SELECT t.* FROM prepapig_etl.%I AS t WHERE t.pipeline_run_id=$1
      ORDER BY to_jsonb(t)::text LIMIT $2 OFFSET $3
    ) q',v_table)
      INTO v_rows USING v_run_id,p_page_size,v_offset;
    RETURN jsonb_build_object('status','ready','table_name',v_table,'pipeline_run_id',v_run_id,
      'page',p_page,'page_size',p_page_size,'has_more',(v_offset+p_page_size)<v_total,
      'total_count',v_total,'rows',v_rows);
END;
$function$;

REVOKE ALL ON FUNCTION public.pipeline_loading_dashboard_page(text,integer,integer) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.pipeline_loading_dashboard_page(text,integer,integer) TO service_role;
