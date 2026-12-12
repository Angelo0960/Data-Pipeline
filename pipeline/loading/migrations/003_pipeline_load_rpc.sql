-- 003: Supabase REST RPCs for atomic Pipeline loading.
-- Requires 001_pipeline_load.sql and 002_loading_full_scope.sql first.
-- No target table, column, RLS policy, or public write grant is changed here.

CREATE OR REPLACE FUNCTION public.pipeline_load_preflight(p_contract jsonb)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $function$
DECLARE
    v_item jsonb;
    v_actual record;
    v_issues jsonb := '[]'::jsonb;
    v_schema text := p_contract->>'schema_name';
    v_table text;
    v_name text;
BEGIN
    IF COALESCE(auth.role(),'') <> 'service_role' THEN
        RETURN jsonb_build_object('status','FAIL','error_code','ROLE_NOT_AUTHORIZED',
                                  'error_message','Loading RPC requires the service_role backend key','issues','[]'::jsonb);
    END IF;
    IF v_schema IS DISTINCT FROM 'prepapig_etl'
       OR jsonb_typeof(p_contract->'tables') IS DISTINCT FROM 'array'
       OR jsonb_typeof(p_contract->'columns') IS DISTINCT FROM 'array'
       OR jsonb_typeof(p_contract->'constraints') IS DISTINCT FROM 'array'
       OR jsonb_typeof(p_contract->'indexes') IS DISTINCT FROM 'array' THEN
        RETURN jsonb_build_object('status','FAIL','error_code','INVALID_SCHEMA_CONTRACT',
                                  'error_message','Loading schema contract is invalid','issues','[]'::jsonb);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = v_schema) THEN
        v_issues := v_issues || jsonb_build_array(jsonb_build_object('code','MISSING_SCHEMA','object',v_schema));
    END IF;
    FOR v_item IN SELECT value FROM jsonb_array_elements(COALESCE(p_contract->'tables','[]'::jsonb)) LOOP
        v_table := v_item #>> '{}';
        IF to_regclass(format('%I.%I',v_schema,v_table)) IS NULL THEN
            v_issues := v_issues || jsonb_build_array(jsonb_build_object('code','MISSING_TABLE','object',v_table));
        END IF;
    END LOOP;
    FOR v_item IN SELECT value FROM jsonb_array_elements(p_contract->'columns') LOOP
        SELECT c.data_type, c.numeric_precision, c.numeric_scale, c.is_nullable
          INTO v_actual
          FROM information_schema.columns c
         WHERE c.table_schema = v_schema
           AND c.table_name = v_item->>'table_name'
           AND c.column_name = v_item->>'column_name';
        IF NOT FOUND THEN
            v_issues := v_issues || jsonb_build_array(jsonb_build_object(
                'code','MISSING_COLUMN','object',(v_item->>'table_name')||'.'||(v_item->>'column_name')));
        ELSIF v_actual.data_type IS DISTINCT FROM v_item->>'data_type'
           OR v_actual.numeric_precision::text IS DISTINCT FROM v_item->>'numeric_precision'
           OR v_actual.numeric_scale::text IS DISTINCT FROM v_item->>'numeric_scale'
           OR v_actual.is_nullable IS DISTINCT FROM v_item->>'is_nullable' THEN
            v_issues := v_issues || jsonb_build_array(jsonb_build_object(
                'code','COLUMN_MISMATCH','object',(v_item->>'table_name')||'.'||(v_item->>'column_name')));
        END IF;
    END LOOP;
    FOR v_item IN SELECT value FROM jsonb_array_elements(COALESCE(p_contract->'constraints','[]'::jsonb)) LOOP
        IF NOT EXISTS (
            SELECT 1 FROM information_schema.table_constraints c
             WHERE c.table_schema = v_schema AND c.table_name = v_item->>'table_name'
               AND c.constraint_name = v_item->>'constraint_name'
        ) THEN
            v_issues := v_issues || jsonb_build_array(jsonb_build_object(
                'code','MISSING_CONSTRAINT','object',(v_item->>'table_name')||'.'||(v_item->>'constraint_name')));
        END IF;
    END LOOP;
    FOR v_item IN SELECT value FROM jsonb_array_elements(COALESCE(p_contract->'indexes','[]'::jsonb)) LOOP
        v_name := v_item #>> '{}';
        IF NOT EXISTS (SELECT 1 FROM pg_indexes i WHERE i.schemaname = v_schema AND i.indexname = v_name) THEN
            v_issues := v_issues || jsonb_build_array(jsonb_build_object('code','MISSING_INDEX','object',v_name));
        END IF;
    END LOOP;
    IF NOT has_schema_privilege(current_user, v_schema, 'USAGE') THEN
        v_issues := v_issues || jsonb_build_array(jsonb_build_object('code','SCHEMA_PERMISSION','object',v_schema));
    END IF;
    FOREACH v_table IN ARRAY ARRAY['pig_batches','feed_records','vaccination_records','expenses',
        'market_price_reports','feed_summary','expense_summary','farm_expense_summary',
        'batch_revenue_summary','estimated_profit','load_runs'] LOOP
        IF NOT has_table_privilege(current_user, format('%I.%I',v_schema,v_table), 'SELECT')
           OR NOT has_table_privilege(current_user, format('%I.%I',v_schema,v_table), 'INSERT')
           OR (v_table <> 'load_runs' AND NOT has_table_privilege(current_user, format('%I.%I',v_schema,v_table), 'DELETE')) THEN
            v_issues := v_issues || jsonb_build_array(jsonb_build_object('code','TABLE_PERMISSION','object',v_table));
        END IF;
    END LOOP;
    RETURN jsonb_build_object(
        'status', CASE WHEN jsonb_array_length(v_issues)=0 THEN 'PASS' ELSE 'FAIL' END,
        'error_code', CASE WHEN jsonb_array_length(v_issues)=0 THEN NULL ELSE 'SCHEMA_PREFLIGHT' END,
        'error_message', CASE WHEN jsonb_array_length(v_issues)=0 THEN '' ELSE 'Destination schema or service-role permissions are incompatible' END,
        'issues', v_issues,
        'checked_at', clock_timestamp()
    );
END;
$function$;

CREATE OR REPLACE FUNCTION public.pipeline_load_bundle(p_bundle jsonb)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $function$
DECLARE
    v_load_id text := p_bundle->>'load_run_id';
    v_run_id text := p_bundle->>'pipeline_run_id';
    v_transform_id text := p_bundle->>'transformation_run_id';
    v_started timestamptz := COALESCE((p_bundle->>'started_at')::timestamptz, clock_timestamp());
    v_ended timestamptz;
    v_tx_start timestamptz := clock_timestamp();
    v_status text := 'FAILED';
    v_pre text := 'NOT_RUN';
    v_post text := 'NOT_RUN';
    v_code text;
    v_message text := '';
    v_retryable boolean := false;
    v_sqlstate text;
    v_policy jsonb := p_bundle->'policy';
    v_meta jsonb := p_bundle->'metadata';
    v_counts jsonb := '{}'::jsonb;
    v_inserted jsonb := '{}'::jsonb;
    v_zeros jsonb := '{}'::jsonb;
    v_received jsonb := p_bundle->'records_received';
    v_table text;
    v_expected bigint;
    v_actual bigint;
    v_inserted_count bigint;
    v_mismatch boolean;
    v_result jsonb;
    v_existing prepapig_etl.load_runs%ROWTYPE;
    v_preflight jsonb;
    v_approval text;
    v_publication text;
    v_duration numeric(12,3);
BEGIN
    IF COALESCE(auth.role(),'') <> 'service_role' THEN
        RAISE EXCEPTION 'Loading RPC requires service_role' USING ERRCODE='42501';
    END IF;
    IF v_load_id IS NULL OR v_run_id IS NULL OR v_transform_id IS NULL THEN
        RAISE EXCEPTION 'Missing run identifiers' USING ERRCODE='22023';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtext('prepapig_etl.load:' || v_run_id));
    SELECT * INTO v_existing FROM prepapig_etl.load_runs WHERE load_run_id = v_load_id;
    IF FOUND THEN
        IF v_existing.pipeline_run_id <> v_run_id OR v_existing.transformation_run_id <> v_transform_id THEN
            RETURN jsonb_build_object('status','FAILED','error_code','IDEMPOTENCY_CONFLICT',
                'error_message','load_run_id was already used for a different run',
                'load_run_id',v_load_id,'pipeline_run_id',v_run_id,'transformation_run_id',v_transform_id,
                'records_received',COALESCE(v_existing.records_received,'{}'::jsonb),
                'records_inserted',COALESCE(v_existing.records_inserted,'{}'::jsonb));
        END IF;
        RETURN to_jsonb(v_existing) || jsonb_build_object('status',v_existing.status);
    END IF;
    BEGIN
        IF jsonb_typeof(p_bundle->'datasets') <> 'object' THEN
            RAISE EXCEPTION 'Missing dataset payload' USING ERRCODE='22023';
        END IF;
        FOREACH v_table IN ARRAY ARRAY['pig_batches','feed_records','vaccination_records','expenses',
            'market_price_reports','feed_summary','expense_summary','farm_expense_summary',
            'batch_revenue_summary','estimated_profit'] LOOP
            IF jsonb_typeof(p_bundle->'datasets'->v_table) <> 'array' THEN
                RAISE EXCEPTION 'Missing dataset' USING ERRCODE='22023';
            END IF;
            v_expected := jsonb_array_length(p_bundle->'datasets'->v_table);
            v_counts := v_counts || jsonb_build_object(v_table,v_expected);
            v_zeros := v_zeros || jsonb_build_object(v_table,0);
        END LOOP;
        IF v_received IS DISTINCT FROM v_counts THEN
            RAISE EXCEPTION 'Incoming record counts do not reconcile' USING ERRCODE='22023';
        END IF;
        v_preflight := public.pipeline_load_preflight(p_bundle->'schema_contract');
        IF v_preflight->>'status' IS DISTINCT FROM 'PASS' THEN
            v_pre := 'FAIL';
            RAISE EXCEPTION 'Destination schema preflight failed' USING ERRCODE='P0001';
        END IF;
        v_pre := 'PASS';
        IF v_meta->>'handover_decision' IS DISTINCT FROM 'APPROVED'
           OR v_meta->>'transformation_status' IS DISTINCT FROM 'PASS'
           OR COALESCE((v_meta->>'quarantined_rows')::integer, -1) <> 0 THEN
            RAISE EXCEPTION 'Transformation handover is not approved' USING ERRCODE='22023';
        END IF;
        v_approval := p_bundle->>'financial_approval_status';
        v_publication := p_bundle->>'publication_status';
        IF v_approval IS NULL OR v_approval NOT IN ('APPROVED','NOT_APPROVED')
           OR v_meta->>'financial_approval_status' IS DISTINCT FROM v_approval
           OR (SELECT count(*) FROM jsonb_array_elements(p_bundle->'datasets'->'estimated_profit')) <> 1
           OR (p_bundle->'datasets'->'estimated_profit'->0->>'approval_status') IS DISTINCT FROM v_approval THEN
            RAISE EXCEPTION 'Financial approval evidence is inconsistent' USING ERRCODE='22023';
        END IF;
        IF v_publication = 'APPROVED' AND (
             v_approval <> 'APPROVED'
             OR p_bundle->'datasets'->'estimated_profit'->0->>'financial_context_validation_status' IS DISTINCT FROM 'VERIFIED'
             OR p_bundle->'datasets'->'estimated_profit'->0->>'estimation_status' IS DISTINCT FROM 'VERIFIED_COMPLETE'
        ) THEN
            RAISE EXCEPTION 'Financial publication eligibility was not met' USING ERRCODE='22023';
        ELSIF v_publication IS NULL OR v_publication NOT IN ('APPROVED','HOLD') THEN
            RAISE EXCEPTION 'Invalid financial publication status' USING ERRCODE='22023';
        END IF;
        IF COALESCE((v_policy->>'storage_available_bytes')::bigint, -1) <
           COALESCE((v_policy->>'estimated_required_bytes')::bigint, -1) +
           COALESCE((v_policy->>'storage_reserve_bytes')::bigint, -1) THEN
            RAISE EXCEPTION 'Insufficient storage capacity or reserve' USING ERRCODE='22023';
        END IF;
        IF COALESCE((v_policy->>'max_duration_seconds')::numeric,0) <= 0 THEN
            RAISE EXCEPTION 'Maximum loading duration is not configured' USING ERRCODE='22023';
        END IF;
        v_post := 'NOT_RUN';
        FOREACH v_table IN ARRAY ARRAY['batch_revenue_summary','estimated_profit','feed_records',
            'vaccination_records','expenses','feed_summary','expense_summary','farm_expense_summary',
            'market_price_reports','pig_batches'] LOOP
            EXECUTE format('DELETE FROM prepapig_etl.%I WHERE pipeline_run_id = $1',v_table) USING v_run_id;
        END LOOP;
        FOREACH v_table IN ARRAY ARRAY['pig_batches','market_price_reports','feed_records',
            'vaccination_records','expenses','feed_summary','expense_summary','farm_expense_summary',
            'batch_revenue_summary','estimated_profit'] LOOP
            EXECUTE format('INSERT INTO prepapig_etl.%I SELECT * FROM jsonb_populate_recordset(NULL::prepapig_etl.%I, $1)',v_table,v_table)
                USING p_bundle->'datasets'->v_table;
            GET DIAGNOSTICS v_inserted_count = ROW_COUNT;
            v_inserted := v_inserted || jsonb_build_object(v_table,v_inserted_count);
        END LOOP;
        FOREACH v_table IN ARRAY ARRAY['pig_batches','feed_records','vaccination_records','expenses',
            'market_price_reports','feed_summary','expense_summary','farm_expense_summary',
            'batch_revenue_summary','estimated_profit'] LOOP
            v_expected := (v_counts->>v_table)::bigint;
            EXECUTE format('SELECT count(*) FROM prepapig_etl.%I WHERE pipeline_run_id=$1',v_table)
                INTO v_actual USING v_run_id;
            IF v_actual <> v_expected THEN
                RAISE EXCEPTION 'Persisted row count does not match request' USING ERRCODE='P0001';
            END IF;
            EXECUTE format(
                'SELECT EXISTS (SELECT to_jsonb(src) FROM jsonb_populate_recordset(NULL::prepapig_etl.%1$I,$2->''datasets''->%2$L) src EXCEPT ALL SELECT to_jsonb(dst) FROM prepapig_etl.%1$I dst WHERE dst.pipeline_run_id=$1)',
                v_table,v_table)
                INTO v_mismatch USING v_run_id,p_bundle;
            IF v_mismatch THEN
                RAISE EXCEPTION 'Persisted values do not match approved bundle' USING ERRCODE='P0001';
            END IF;
        END LOOP;
        v_duration := round(extract(epoch FROM clock_timestamp()-v_tx_start)::numeric,3);
        IF v_duration > (v_policy->>'max_duration_seconds')::numeric THEN
            RAISE EXCEPTION 'Maximum loading duration exceeded' USING ERRCODE='57014';
        END IF;
        v_ended := clock_timestamp();
        v_post := 'PASS';
        v_status := 'SUCCESS';
        INSERT INTO prepapig_etl.load_runs (
            load_run_id,pipeline_run_id,transformation_run_id,status,started_at,ended_at,row_counts,error_message,
            window_start,window_end,load_type,financial_approval_status,publication_status,batch_ids,
            records_received,records_inserted,records_updated,records_rejected,pre_load_result,post_load_result,
            error_code,duration_seconds,load_code_version,operational_policy_status
        ) VALUES (
            v_load_id,v_run_id,v_transform_id,v_status,v_started,v_ended,v_counts,'',
            NULLIF(p_bundle->>'window_start','')::timestamptz,NULLIF(p_bundle->>'window_end','')::timestamptz,
            'RUN_SCOPED_REPLACEMENT',v_approval,v_publication,COALESCE(p_bundle->'batch_ids','[]'::jsonb),
            v_counts,v_inserted,v_zeros,v_zeros,'PASS','PASS',NULL,v_duration,
            COALESCE(p_bundle->>'load_code_version','unknown'),COALESCE(p_bundle->>'operational_policy_status','NOT_CONFIGURED')
        );
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_sqlstate = RETURNED_SQLSTATE;
        v_ended := clock_timestamp();
        v_duration := round(extract(epoch FROM v_ended-v_tx_start)::numeric,3);
        v_status := 'FAILED';
        v_post := CASE WHEN v_pre='PASS' THEN 'FAIL' ELSE 'NOT_RUN' END;
        v_code := v_sqlstate;
        v_retryable := v_sqlstate IN ('40001','40P01','55P03');
        v_message := CASE v_sqlstate
            WHEN '23503' THEN 'Foreign-key validation failed'
            WHEN '23505' THEN 'Duplicate record or primary-key validation failed'
            WHEN '22P02' THEN 'Data type validation failed'
            WHEN '57014' THEN 'Maximum loading duration exceeded'
            WHEN '42501' THEN 'Loading permission validation failed'
            WHEN 'P0001' THEN 'Schema, insertion, or persisted-data verification failed'
            ELSE 'Loading transaction failed validation'
        END;
        v_inserted := v_zeros;
    END;
    IF v_status = 'FAILED' THEN
        BEGIN
            INSERT INTO prepapig_etl.load_runs (
                load_run_id,pipeline_run_id,transformation_run_id,status,started_at,ended_at,row_counts,error_message,
                window_start,window_end,load_type,financial_approval_status,publication_status,batch_ids,
                records_received,records_inserted,records_updated,records_rejected,pre_load_result,post_load_result,
                error_code,duration_seconds,load_code_version,operational_policy_status
            ) VALUES (
                v_load_id,v_run_id,v_transform_id,'FAILED',v_started,v_ended,v_counts,v_message,
                NULLIF(p_bundle->>'window_start','')::timestamptz,NULLIF(p_bundle->>'window_end','')::timestamptz,
                'RUN_SCOPED_REPLACEMENT',COALESCE(v_approval,'UNKNOWN'),COALESCE(v_publication,'HOLD'),
                COALESCE(p_bundle->'batch_ids','[]'::jsonb),COALESCE(v_received,'{}'::jsonb),v_inserted,v_zeros,v_counts,
                v_pre,v_post,v_code,v_duration,COALESCE(p_bundle->>'load_code_version','unknown'),
                COALESCE(p_bundle->>'operational_policy_status','NOT_CONFIGURED')
            );
        EXCEPTION WHEN OTHERS THEN
            -- Local audit remains authoritative if even the remote ledger is unavailable.
            NULL;
        END;
    END IF;
    RETURN jsonb_build_object(
        'status',v_status,'load_status',v_status,'load_run_id',v_load_id,
        'pipeline_run_id',v_run_id,'transformation_run_id',v_transform_id,
        'started_at',v_started,'ended_at',v_ended,'duration_seconds',v_duration,
        'row_counts',v_counts,'records_received',COALESCE(v_received,'{}'::jsonb),
        'records_inserted',v_inserted,'records_updated',v_zeros,
        'records_rejected',CASE WHEN v_status='SUCCESS' THEN v_zeros ELSE v_counts END,
        'pre_load_result',v_pre,'post_load_result',v_post,
        'financial_approval_status',COALESCE(v_approval,'UNKNOWN'),
        'publication_status',COALESCE(v_publication,'HOLD'),
        'operational_policy_status',COALESCE(p_bundle->>'operational_policy_status','NOT_CONFIGURED'),
        'error_code',v_code,'error_message',v_message,'retryable',v_retryable
    );
END;
$function$;

CREATE OR REPLACE FUNCTION public.pipeline_load_status(p_load_run_id text)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $function$
DECLARE v_row prepapig_etl.load_runs%ROWTYPE;
BEGIN
    IF COALESCE(auth.role(),'') <> 'service_role' THEN
        RAISE EXCEPTION 'Loading RPC requires service_role' USING ERRCODE='42501';
    END IF;
    SELECT * INTO v_row FROM prepapig_etl.load_runs WHERE load_run_id=p_load_run_id;
    IF NOT FOUND THEN
        RETURN jsonb_build_object('status','NOT_FOUND','load_run_id',p_load_run_id);
    END IF;
    RETURN to_jsonb(v_row) || jsonb_build_object('status',v_row.status);
END;
$function$;

CREATE OR REPLACE FUNCTION public.pipeline_loading_dashboard()
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $function$
DECLARE v_run prepapig_etl.load_runs%ROWTYPE;
        v_latest prepapig_etl.load_runs%ROWTYPE;
        v_runs jsonb;
        v_data_run jsonb;
        v_expense jsonb;
        v_farm_expense jsonb;
        v_feed jsonb;
        v_recent jsonb;
        v_revenue jsonb;
        v_profit jsonb;
        v_expense_count bigint;
        v_totals jsonb;
        v_overview jsonb;
        v_market jsonb;
        v_market_price_report_id uuid;
BEGIN
    IF COALESCE(auth.role(),'') <> 'service_role' THEN
        RAISE EXCEPTION 'Loading RPC requires service_role' USING ERRCODE='42501';
    END IF;
    SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY r.started_at DESC NULLS LAST),'[]'::jsonb)
      INTO v_runs FROM (SELECT * FROM prepapig_etl.load_runs ORDER BY started_at DESC NULLS LAST LIMIT 50) r;
    SELECT * INTO v_latest FROM prepapig_etl.load_runs ORDER BY started_at DESC NULLS LAST LIMIT 1;
    SELECT * INTO v_run FROM prepapig_etl.load_runs WHERE status='SUCCESS'
      ORDER BY ended_at DESC NULLS LAST,started_at DESC LIMIT 1;
    IF v_run.load_run_id IS NULL THEN
        RETURN jsonb_build_object('database_status','ready','message','Supabase connected; no successful load is recorded yet.',
          'latest_load',CASE WHEN v_latest.load_run_id IS NULL THEN NULL ELSE to_jsonb(v_latest) END,
          'data_run',NULL,'load_runs',v_runs,'expense_summary','[]'::jsonb,'farm_expense_summary','[]'::jsonb,
          'feed_summary','[]'::jsonb,'recent_expenses','[]'::jsonb,'expenses_total_count',0,
          'recent_expenses_limit',100,'batch_revenue_summary','[]'::jsonb,'estimated_profit',NULL,
          'expense_totals',jsonb_build_object('batch_expenses',0,'general_farm_expenses',0,'total_expenses',0),
          'farm_overview',NULL,'market_price_report',NULL);
    END IF;
    SELECT jsonb_build_object('pipeline_run_id',v_run.pipeline_run_id,'transformation_run_id',v_run.transformation_run_id,
      'loaded_at',COALESCE(v_run.ended_at,v_run.started_at),'publication_status',v_run.publication_status,
      'financial_approval_status',v_run.financial_approval_status,'records_received',COALESCE(v_run.records_received,v_run.row_counts),
      'records_inserted',v_run.records_inserted) INTO v_data_run;
    SELECT COALESCE(jsonb_agg(jsonb_build_object('batch_id',e.batch_id,'batch_code',b.batch_code,
      'total_expense',e.total_expense,'window_start',e.window_start,'window_end',e.window_end)
      ORDER BY e.total_expense DESC NULLS LAST,e.batch_id),'[]'::jsonb) INTO v_expense
      FROM prepapig_etl.expense_summary e LEFT JOIN prepapig_etl.pig_batches b
        ON b.pipeline_run_id=e.pipeline_run_id AND b.id=e.batch_id WHERE e.pipeline_run_id=v_run.pipeline_run_id;
    SELECT COALESCE(jsonb_agg(jsonb_build_object(
      'expense_type',f.expense_type,'record_count',f.record_count,'total_expense',f.total_expense,
      'window_start',f.window_start,'window_end',f.window_end)
      ORDER BY f.total_expense DESC NULLS LAST,f.expense_type),'[]'::jsonb)
      INTO v_farm_expense FROM prepapig_etl.farm_expense_summary f WHERE f.pipeline_run_id=v_run.pipeline_run_id;
    SELECT COALESCE(jsonb_agg(jsonb_build_object('batch_id',f.batch_id,'batch_code',b.batch_code,
      'total_feed_kg',f.total_feed_kg,'window_start',f.window_start,'window_end',f.window_end)
      ORDER BY f.total_feed_kg DESC NULLS LAST,f.batch_id),'[]'::jsonb) INTO v_feed
      FROM prepapig_etl.feed_summary f LEFT JOIN prepapig_etl.pig_batches b
        ON b.pipeline_run_id=f.pipeline_run_id AND b.id=f.batch_id WHERE f.pipeline_run_id=v_run.pipeline_run_id;
    SELECT count(*) INTO v_expense_count FROM prepapig_etl.expenses WHERE pipeline_run_id=v_run.pipeline_run_id;
    SELECT COALESCE(jsonb_agg(jsonb_build_object('id',e.id,'batch_id',e.batch_id,'batch_code',b.batch_code,
      'expense_type',e.expense_type,'amount',e.amount,'expense_date',e.expense_date,'description',e.description)
      ORDER BY e.expense_date DESC,e.id),'[]'::jsonb) INTO v_recent FROM
      (SELECT * FROM prepapig_etl.expenses WHERE pipeline_run_id=v_run.pipeline_run_id ORDER BY expense_date DESC,id LIMIT 100) e
      LEFT JOIN prepapig_etl.pig_batches b ON b.pipeline_run_id=e.pipeline_run_id AND b.id=e.batch_id;
    SELECT COALESCE(jsonb_agg(jsonb_build_object(
      'batch_id',r.batch_id,'batch_code',r.batch_code,'batch_status',r.batch_status,
      'active_pig_count',r.active_pig_count,'total_batch_weight_kg',r.total_batch_weight_kg,
      'weight_basis',r.weight_basis,'market_price_unit',r.market_price_unit,
      'estimated_revenue_min',r.estimated_revenue_min,'estimated_revenue_max',r.estimated_revenue_max,
      'estimate_status',r.estimate_status)
      ORDER BY r.batch_code,r.batch_id),'[]'::jsonb) INTO v_revenue
      FROM prepapig_etl.batch_revenue_summary r WHERE r.pipeline_run_id=v_run.pipeline_run_id;
    SELECT p.market_price_report_id, jsonb_build_object(
      'currency',p.currency,'market_price_cache_status',p.market_price_cache_status,
      'market_price_classification',p.market_price_classification,
      'financial_context_validation_status',p.financial_context_validation_status,
      'expense_coverage_status',p.expense_coverage_status,'estimation_status',p.estimation_status,
      'approval_status',p.approval_status,'publication_status',v_run.publication_status,
      'eligible_batch_count',p.eligible_batch_count,'ineligible_batch_count',p.ineligible_batch_count,
      'total_recorded_expenses',p.total_recorded_expenses,
      'total_estimated_revenue_min',p.total_estimated_revenue_min,
      'total_estimated_revenue_max',p.total_estimated_revenue_max,
      'estimated_profit_min',p.estimated_profit_min,'estimated_profit_max',p.estimated_profit_max,
      'profit_margin_min_percent',p.profit_margin_min_percent,
      'profit_margin_max_percent',p.profit_margin_max_percent,
      'market_price_min_per_kg',p.market_price_min_per_kg,
      'market_price_max_per_kg',p.market_price_max_per_kg,
      'market_price_unit',p.market_price_unit,'market_price_status',p.market_price_status)
      INTO v_market_price_report_id,v_profit
      FROM prepapig_etl.estimated_profit p WHERE p.pipeline_run_id=v_run.pipeline_run_id LIMIT 1;
    SELECT jsonb_build_object(
      'batch_expenses',COALESCE((SELECT sum(amount) FROM prepapig_etl.expenses WHERE pipeline_run_id=v_run.pipeline_run_id AND batch_id IS NOT NULL),0),
      'general_farm_expenses',COALESCE((SELECT sum(amount) FROM prepapig_etl.expenses WHERE pipeline_run_id=v_run.pipeline_run_id AND batch_id IS NULL),0),
      'total_expenses',COALESCE((SELECT sum(amount) FROM prepapig_etl.expenses WHERE pipeline_run_id=v_run.pipeline_run_id),0),
      'expense_record_count',v_expense_count) INTO v_totals;
    SELECT jsonb_build_object(
      'active_batch_count',count(*) FILTER (WHERE upper(COALESCE(status,''))='ACTIVE'),
      'active_pig_count',COALESCE(sum(pig_count) FILTER (WHERE upper(COALESCE(status,''))='ACTIVE'),0),
      'eligible_batch_count',NULLIF(v_profit->>'eligible_batch_count','')::integer,
      'ineligible_batch_count',NULLIF(v_profit->>'ineligible_batch_count','')::integer)
      INTO v_overview FROM prepapig_etl.pig_batches WHERE pipeline_run_id=v_run.pipeline_run_id;
    SELECT jsonb_build_object(
        'id',m.id,'price_min',m.price_min,'price_max',m.price_max,'price_unit',m.price_unit,
        'status',m.status,'confidence',m.confidence,'expires_at',m.expires_at,
        'price_cache_status',m.price_cache_status,'price_classification',m.price_classification,
        'summary',m.summary,
        'is_synthetic',lower(COALESCE(m.source_record->>'is_synthetic','false'))='true')
      INTO v_market FROM prepapig_etl.market_price_reports m
      WHERE m.pipeline_run_id=v_run.pipeline_run_id AND m.id=v_market_price_report_id LIMIT 1;
    RETURN jsonb_build_object('database_status','ready','message','Loaded tables are read from the latest successful pipeline run.',
      'latest_load',CASE WHEN v_latest.load_run_id IS NULL THEN NULL ELSE to_jsonb(v_latest) END,
      'data_run',v_data_run,'load_runs',v_runs,'expense_summary',v_expense,'farm_expense_summary',v_farm_expense,
      'feed_summary',v_feed,'recent_expenses',v_recent,'expenses_total_count',v_expense_count,
      'recent_expenses_limit',100,'batch_revenue_summary',v_revenue,'estimated_profit',v_profit,
      'expense_totals',v_totals,'farm_overview',v_overview,'market_price_report',v_market);
END;
$function$;

REVOKE ALL ON FUNCTION public.pipeline_load_preflight(jsonb) FROM PUBLIC, anon, authenticated;
REVOKE ALL ON FUNCTION public.pipeline_load_bundle(jsonb) FROM PUBLIC, anon, authenticated;
REVOKE ALL ON FUNCTION public.pipeline_load_status(text) FROM PUBLIC, anon, authenticated;
REVOKE ALL ON FUNCTION public.pipeline_loading_dashboard() FROM PUBLIC, anon, authenticated;

GRANT EXECUTE ON FUNCTION public.pipeline_load_preflight(jsonb) TO service_role;
GRANT EXECUTE ON FUNCTION public.pipeline_load_bundle(jsonb) TO service_role;
GRANT EXECUTE ON FUNCTION public.pipeline_load_status(text) TO service_role;
GRANT EXECUTE ON FUNCTION public.pipeline_loading_dashboard() TO service_role;