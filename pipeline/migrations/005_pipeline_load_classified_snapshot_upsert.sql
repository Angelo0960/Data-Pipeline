-- Preserve the previous load ledger while adding the identity result needed
-- for idempotent status reads after an ambiguous RPC response.
ALTER TABLE prepapig_etl.load_runs
    ADD COLUMN IF NOT EXISTS record_classification jsonb NOT NULL DEFAULT '{}'::jsonb;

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
    v_updated jsonb := '{}'::jsonb;
    v_zeros jsonb := '{}'::jsonb;
    v_classification jsonb := '{}'::jsonb;
    v_dataset_class jsonb;
    v_received jsonb := p_bundle->'records_received';
    v_table text;
    v_expected bigint;
    v_actual bigint;
    v_inserted_count bigint;
    v_updated_count bigint;
    v_expected_new bigint;
    v_expected_existing bigint;
    v_mismatch boolean;
    v_key_columns text[];
    v_key_arguments text;
    v_key_condition text;
    v_identity_expression text;
    v_conflict_columns text;
    v_update_set text;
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
                'records_inserted',COALESCE(v_existing.records_inserted,'{}'::jsonb),
                'records_updated',COALESCE(v_existing.records_updated,'{}'::jsonb),
                'record_classification',COALESCE(v_existing.record_classification,'{}'::jsonb));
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

        -- Classify each input row by the destination constraint key, always
        -- including pipeline_run_id so another run can never match it.
        FOREACH v_table IN ARRAY ARRAY['pig_batches','market_price_reports','feed_records',
            'vaccination_records','expenses','feed_summary','expense_summary','farm_expense_summary',
            'batch_revenue_summary','estimated_profit'] LOOP
            CASE v_table
                WHEN 'pig_batches' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'feed_records' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'vaccination_records' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'expenses' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'market_price_reports' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'feed_summary' THEN v_key_columns := ARRAY['pipeline_run_id','batch_id','window_start','window_end'];
                WHEN 'expense_summary' THEN v_key_columns := ARRAY['pipeline_run_id','batch_id','window_start','window_end'];
                WHEN 'farm_expense_summary' THEN v_key_columns := ARRAY['pipeline_run_id','expense_type','window_start','window_end'];
                WHEN 'batch_revenue_summary' THEN v_key_columns := ARRAY['pipeline_run_id','batch_id'];
                WHEN 'estimated_profit' THEN v_key_columns := ARRAY['pipeline_run_id'];
            END CASE;
            SELECT string_agg(format('%L, src.%I', key_column, key_column), ','),
                   string_agg(format('dst.%I IS NOT DISTINCT FROM src.%I', key_column, key_column), ' AND '),
                   string_agg(format('%I', key_column), ', ')
              INTO v_key_arguments, v_key_condition, v_conflict_columns
              FROM unnest(v_key_columns) AS keys(key_column);
            v_identity_expression := 'jsonb_build_object(' || v_key_arguments || ')';

            EXECUTE format(
                'SELECT EXISTS (SELECT 1 FROM jsonb_populate_recordset(NULL::prepapig_etl.%1$I,$1) src WHERE src.pipeline_run_id IS DISTINCT FROM $2)',
                v_table)
                INTO v_mismatch USING p_bundle->'datasets'->v_table, v_run_id;
            IF v_mismatch THEN
                RAISE EXCEPTION 'Dataset contains a different pipeline run' USING ERRCODE='22023';
            END IF;
            EXECUTE format(
                'SELECT EXISTS (SELECT 1 FROM (SELECT %1$s AS identity FROM jsonb_populate_recordset(NULL::prepapig_etl.%2$I,$1) src) keys GROUP BY identity HAVING count(*) > 1)',
                v_identity_expression,v_table)
                INTO v_mismatch USING p_bundle->'datasets'->v_table;
            IF v_mismatch THEN
                RAISE EXCEPTION 'Duplicate input identity' USING ERRCODE='23505';
            END IF;
            -- pig_batches_run_code_uq remains enforced in addition to the primary key;
            -- duplicate incoming batch codes are rejected before any destination write.
            IF v_table = 'pig_batches' THEN
                EXECUTE 'SELECT EXISTS (SELECT 1 FROM (SELECT src.batch_code FROM jsonb_populate_recordset(NULL::prepapig_etl.pig_batches,$1) src GROUP BY src.batch_code HAVING count(*) > 1) duplicate_codes)'
                    INTO v_mismatch USING p_bundle->'datasets'->v_table;
                IF v_mismatch THEN
                    RAISE EXCEPTION 'Duplicate input pig batch code' USING ERRCODE='23505';
                END IF;
            END IF;

            EXECUTE format(
                'SELECT jsonb_build_object(''existing'',COALESCE(jsonb_agg(identity) FILTER (WHERE exists_match),''[]''::jsonb),''new'',COALESCE(jsonb_agg(identity) FILTER (WHERE NOT exists_match),''[]''::jsonb)) FROM (SELECT %1$s AS identity, EXISTS (SELECT 1 FROM prepapig_etl.%2$I dst WHERE %3$s) AS exists_match FROM jsonb_populate_recordset(NULL::prepapig_etl.%2$I,$1) src) classified',
                v_identity_expression,v_table,v_key_condition)
                INTO v_dataset_class USING p_bundle->'datasets'->v_table;
            v_classification := v_classification || jsonb_build_object(v_table,COALESCE(v_dataset_class,'{}'::jsonb));
        END LOOP;

        -- Remove only stale rows from this pipeline run, child tables first.
        -- Other runs are neither candidates for deletion nor classification.
        FOREACH v_table IN ARRAY ARRAY['batch_revenue_summary','estimated_profit','feed_records',
            'vaccination_records','expenses','feed_summary','expense_summary','farm_expense_summary',
            'market_price_reports','pig_batches'] LOOP
            CASE v_table
                WHEN 'pig_batches' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'feed_records' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'vaccination_records' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'expenses' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'market_price_reports' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'feed_summary' THEN v_key_columns := ARRAY['pipeline_run_id','batch_id','window_start','window_end'];
                WHEN 'expense_summary' THEN v_key_columns := ARRAY['pipeline_run_id','batch_id','window_start','window_end'];
                WHEN 'farm_expense_summary' THEN v_key_columns := ARRAY['pipeline_run_id','expense_type','window_start','window_end'];
                WHEN 'batch_revenue_summary' THEN v_key_columns := ARRAY['pipeline_run_id','batch_id'];
                WHEN 'estimated_profit' THEN v_key_columns := ARRAY['pipeline_run_id'];
            END CASE;
            SELECT string_agg(format('dst.%I IS NOT DISTINCT FROM src.%I', key_column, key_column), ' AND ')
              INTO v_key_condition
              FROM unnest(v_key_columns) AS keys(key_column);
            EXECUTE format(
                'DELETE FROM prepapig_etl.%1$I dst WHERE dst.pipeline_run_id=$1 AND NOT EXISTS (SELECT 1 FROM jsonb_populate_recordset(NULL::prepapig_etl.%1$I,$2) src WHERE %2$s)',
                v_table,v_key_condition)
                USING v_run_id,p_bundle->'datasets'->v_table;
        END LOOP;

        -- Update matched identities and insert only identities classified new.
        FOREACH v_table IN ARRAY ARRAY['pig_batches','market_price_reports','feed_records',
            'vaccination_records','expenses','feed_summary','expense_summary','farm_expense_summary',
            'batch_revenue_summary','estimated_profit'] LOOP
            CASE v_table
                WHEN 'pig_batches' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'feed_records' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'vaccination_records' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'expenses' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'market_price_reports' THEN v_key_columns := ARRAY['pipeline_run_id','id'];
                WHEN 'feed_summary' THEN v_key_columns := ARRAY['pipeline_run_id','batch_id','window_start','window_end'];
                WHEN 'expense_summary' THEN v_key_columns := ARRAY['pipeline_run_id','batch_id','window_start','window_end'];
                WHEN 'farm_expense_summary' THEN v_key_columns := ARRAY['pipeline_run_id','expense_type','window_start','window_end'];
                WHEN 'batch_revenue_summary' THEN v_key_columns := ARRAY['pipeline_run_id','batch_id'];
                WHEN 'estimated_profit' THEN v_key_columns := ARRAY['pipeline_run_id'];
            END CASE;
            SELECT string_agg(format('dst.%I IS NOT DISTINCT FROM src.%I', key_column, key_column), ' AND '),
                   string_agg(format('%I', key_column), ', ')
              INTO v_key_condition, v_conflict_columns
              FROM unnest(v_key_columns) AS keys(key_column);
            SELECT string_agg(format('%1$I = src.%1$I', column_name), ', ')
              INTO v_update_set
              FROM information_schema.columns
              WHERE table_schema='prepapig_etl' AND table_name=v_table
                AND column_name <> ALL(v_key_columns);
            IF v_update_set IS NULL THEN
                RAISE EXCEPTION 'No updatable columns for target dataset' USING ERRCODE='P0001';
            END IF;
            EXECUTE format(
                'UPDATE prepapig_etl.%1$I dst SET %2$s FROM jsonb_populate_recordset(NULL::prepapig_etl.%1$I,$1) src WHERE %3$s',
                v_table,v_update_set,v_key_condition)
                USING p_bundle->'datasets'->v_table;
            GET DIAGNOSTICS v_updated_count = ROW_COUNT;
            v_expected_existing := jsonb_array_length(v_classification->v_table->'existing');
            IF v_updated_count <> v_expected_existing THEN
                RAISE EXCEPTION 'Existing identity update count does not reconcile' USING ERRCODE='P0001';
            END IF;
            v_updated := v_updated || jsonb_build_object(v_table,v_updated_count);

            EXECUTE format(
                'INSERT INTO prepapig_etl.%1$I SELECT src.* FROM jsonb_populate_recordset(NULL::prepapig_etl.%1$I,$1) src WHERE NOT EXISTS (SELECT 1 FROM prepapig_etl.%1$I dst WHERE %2$s) ON CONFLICT (%3$s) DO NOTHING',
                v_table,v_key_condition,v_conflict_columns)
                USING p_bundle->'datasets'->v_table;
            GET DIAGNOSTICS v_inserted_count = ROW_COUNT;
            v_expected_new := jsonb_array_length(v_classification->v_table->'new');
            IF v_inserted_count <> v_expected_new THEN
                RAISE EXCEPTION 'New identity insert count does not reconcile' USING ERRCODE='P0001';
            END IF;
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
            records_received,records_inserted,records_updated,records_rejected,record_classification,
            pre_load_result,post_load_result,error_code,duration_seconds,load_code_version,operational_policy_status
        ) VALUES (
            v_load_id,v_run_id,v_transform_id,v_status,v_started,v_ended,v_counts,'',
            NULLIF(p_bundle->>'window_start','')::timestamptz,NULLIF(p_bundle->>'window_end','')::timestamptz,
            'RUN_SCOPED_CLASSIFIED_SNAPSHOT_UPSERT',v_approval,v_publication,COALESCE(p_bundle->'batch_ids','[]'::jsonb),
            v_counts,v_inserted,v_updated,v_zeros,v_classification,'PASS','PASS',NULL,v_duration,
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
        v_updated := v_zeros;
    END;

    IF v_status = 'FAILED' THEN
        BEGIN
            INSERT INTO prepapig_etl.load_runs (
                load_run_id,pipeline_run_id,transformation_run_id,status,started_at,ended_at,row_counts,error_message,
                window_start,window_end,load_type,financial_approval_status,publication_status,batch_ids,
                records_received,records_inserted,records_updated,records_rejected,record_classification,
                pre_load_result,post_load_result,error_code,duration_seconds,load_code_version,operational_policy_status
            ) VALUES (
                v_load_id,v_run_id,v_transform_id,'FAILED',v_started,v_ended,v_counts,v_message,
                NULLIF(p_bundle->>'window_start','')::timestamptz,NULLIF(p_bundle->>'window_end','')::timestamptz,
                'RUN_SCOPED_CLASSIFIED_SNAPSHOT_UPSERT',COALESCE(v_approval,'UNKNOWN'),COALESCE(v_publication,'HOLD'),
                COALESCE(p_bundle->'batch_ids','[]'::jsonb),COALESCE(v_received,'{}'::jsonb),v_inserted,v_updated,v_counts,
                COALESCE(v_classification,'{}'::jsonb),v_pre,v_post,v_code,v_duration,
                COALESCE(p_bundle->>'load_code_version','unknown'),COALESCE(p_bundle->>'operational_policy_status','NOT_CONFIGURED')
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
        'records_inserted',v_inserted,'records_updated',v_updated,
        'records_rejected',CASE WHEN v_status='SUCCESS' THEN v_zeros ELSE v_counts END,
        'record_classification',COALESCE(v_classification,'{}'::jsonb),
        'pre_load_result',v_pre,'post_load_result',v_post,
        'financial_approval_status',COALESCE(v_approval,'UNKNOWN'),
        'publication_status',COALESCE(v_publication,'HOLD'),
        'operational_policy_status',COALESCE(p_bundle->>'operational_policy_status','NOT_CONFIGURED'),
        'error_code',v_code,'error_message',v_message,'retryable',v_retryable
    );
END;
$function$;

REVOKE ALL ON FUNCTION public.pipeline_load_bundle(jsonb) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.pipeline_load_bundle(jsonb) TO service_role;
