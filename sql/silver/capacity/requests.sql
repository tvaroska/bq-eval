-- Silver Capacity Extension `requests` Table Function (`silver_open`, `M19-0`, `ADR-028`, `ADR-032`, `ADR-048`, `ADR-049`, `ADR-079`).
-- Dual-format adapter over custom-gateway (`inference_request`) and native Gemini platform (`aiplatform.googleapis.com/inference_request`)
-- platform logs (`${PLATFORM_LOGS_DATASET_ID}.${PLATFORM_LOGS_TABLE_ID}`), keyed by `(client_request_id, span_id, attempt_index)`,
-- resolving caller `trace_owner_app_id` via SCD-2 `app_registry`, converting Claude exclusive `input_tokens` to inclusive,
-- scanning all `httpHeaders["x-vertex-ai-llm-request-type"].values[]` elements, and emitting honest `tier_source` and `throttle_cause`.

CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${SILVER_OPEN_DATASET}.requests`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  WITH base_logs AS (
    SELECT
      l.insert_id,
      l.timestamp AS log_timestamp,
      l.receive_timestamp,
      l.trace,
      l.span_id AS raw_span_id,
      l.resource.labels AS res_labels,
      l.labels,
      l.json_payload,
      l.otel,
      (
        l.log_id = 'aiplatform.googleapis.com/inference_request'
        OR REGEXP_CONTAINS(
          COALESCE(l.log_name, ''),
          r'/logs/aiplatform\.googleapis\.com(?:%2F|/)inference_request$'
        )
      ) AS is_native_log,
      (NULLIF(TO_JSON_STRING(JSON_QUERY(l.json_payload, '$.generateContentDetails.usageMetadata')), 'null') IS NOT NULL) AS has_native_gc,
      (NULLIF(TO_JSON_STRING(JSON_QUERY(l.json_payload, '$.rawPredictDetails.usageMetadata')), 'null') IS NOT NULL) AS has_native_rp,
      LOWER(
        COALESCE(
          TO_JSON_STRING(JSON_QUERY(l.json_payload, '$.httpHeaders."x-vertex-ai-llm-request-type".values')),
          ''
        )
      ) AS req_type_values_json,
      LOWER(
        COALESCE(
          TO_JSON_STRING(JSON_QUERY(l.json_payload, '$.httpHeaders."x-vertex-ai-llm-shared-request-type".values')),
          ''
        )
      ) AS shared_type_values_json,
      UPPER(TRIM(COALESCE(JSON_VALUE(l.json_payload, '$.error.code'), ''))) AS raw_grpc_error_code,
      NULLIF(
        TRIM(
          COALESCE(
            JSON_VALUE(l.json_payload, '$.error.reason'),
            JSON_VALUE(l.json_payload, '$.error.details[0].reason'),
            JSON_VALUE(l.json_payload, '$.error_reason'),
            JSON_VALUE(l.labels, '$.error_reason')
          )
        ),
        ''
      ) AS error_reason
    FROM `${PROJECT_ID}.${PLATFORM_LOGS_DATASET_ID}.${PLATFORM_LOGS_TABLE_ID}` AS l
    WHERE l.timestamp >= TIMESTAMP_SUB(from_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
      AND l.timestamp < TIMESTAMP_ADD(to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
      AND (
        l.log_id = 'inference_request'
        OR REGEXP_CONTAINS(COALESCE(l.log_name, ''), r'/logs/inference_request$')
        OR l.log_id = 'aiplatform.googleapis.com/inference_request'
        OR REGEXP_CONTAINS(
          COALESCE(l.log_name, ''),
          r'/logs/aiplatform\.googleapis\.com(?:%2F|/)inference_request$'
        )
      )
      AND LOWER(
        COALESCE(
          NULLIF(JSON_VALUE(l.resource.labels, '$.model_user_id'), ''),
          NULLIF(JSON_VALUE(l.json_payload, '$.model'), ''),
          ''
        )
      ) != 'count-tokens'
      AND LOWER(TRIM(COALESCE(JSON_VALUE(l.json_payload, '$.method'), ''))) NOT IN ('counttokens', 'count_tokens')
  ),
  extracted_headers AS (
    SELECT
      b.*,
      COALESCE(
        NULLIF(LOWER(JSON_VALUE(b.labels, '$.request_type_header')), ''),
        NULLIF(LOWER(JSON_VALUE(b.json_payload, '$.request_type_header')), ''),
        CASE
          WHEN REGEXP_CONTAINS(b.req_type_values_json, r'"dedicated"') THEN 'dedicated'
          WHEN REGEXP_CONTAINS(b.req_type_values_json, r'"shared"') THEN 'shared'
          ELSE NULLIF(LOWER(JSON_VALUE(b.json_payload, '$.httpHeaders."x-vertex-ai-llm-request-type".values[0]')), '')
        END
      ) AS request_type_header,
      COALESCE(
        NULLIF(LOWER(JSON_VALUE(b.labels, '$.shared_request_type_header')), ''),
        NULLIF(LOWER(JSON_VALUE(b.json_payload, '$.shared_request_type_header')), ''),
        CASE
          WHEN REGEXP_CONTAINS(b.shared_type_values_json, r'"priority"') THEN 'priority'
          WHEN REGEXP_CONTAINS(b.shared_type_values_json, r'"deferred"') THEN 'deferred'
          WHEN REGEXP_CONTAINS(b.shared_type_values_json, r'"offpeak"') THEN 'offpeak'
          WHEN REGEXP_CONTAINS(b.shared_type_values_json, r'"flex"') THEN 'flex'
          WHEN REGEXP_CONTAINS(b.shared_type_values_json, r'"standard"') THEN 'standard'
          ELSE NULLIF(LOWER(JSON_VALUE(b.json_payload, '$.httpHeaders."x-vertex-ai-llm-shared-request-type".values[0]')), '')
        END
      ) AS shared_request_type_header,
      NULLIF(JSON_VALUE(b.json_payload, '$.provisionedThroughput.accountingResource'), '') AS accounting_resource,
      COALESCE(
        NULLIF(JSON_VALUE(b.json_payload, '$.serving_tier'), ''),
        NULLIF(JSON_VALUE(b.json_payload, '$.serving_traffic_type'), ''),
        NULLIF(JSON_VALUE(b.json_payload, '$.trafficType'), ''),
        NULLIF(JSON_VALUE(b.labels, '$."bq_eval.serving_tier"'), '')
      ) AS raw_serving_tier,
      COALESCE(
        NULLIF(JSON_VALUE(b.json_payload, '$.requested_serving_tier'), ''),
        NULLIF(JSON_VALUE(b.json_payload, '$.serviceTier'), ''),
        NULLIF(JSON_VALUE(b.json_payload, '$.service_tier'), ''),
        NULLIF(JSON_VALUE(b.labels, '$."bq_eval.requested_serving_tier"'), '')
      ) AS raw_requested_tier
    FROM base_logs AS b
  ),
  raw_logs AS (
    SELECT
      e.insert_id,
      COALESCE(
        -- BigQuery SAFE_CAST rejects >6 fractional digits; native requestStartTime (and RFC3339Nano gateways) emit nanoseconds.
        SAFE_CAST(REGEXP_REPLACE(JSON_VALUE(e.json_payload, '$.request_time'), r'(\.\d{6})\d+', r'\1') AS TIMESTAMP),
        SAFE_CAST(REGEXP_REPLACE(JSON_VALUE(e.json_payload, '$.requestStartTime'), r'(\.\d{6})\d+', r'\1') AS TIMESTAMP),
        e.log_timestamp
      ) AS request_time,
      e.log_timestamp,
      e.receive_timestamp,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.client_request_id'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$."x-client-request-id"'), ''),
        NULLIF(JSON_VALUE(e.labels, '$.client_request_id'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."x-client-request-id"'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.httpHeaders."x-goog-agent-platform-observability-label-client-request-id".values[0]'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.httpHeaders."x-client-request-id".values[0]'), ''),
        IF(e.is_native_log, NULLIF(e.insert_id, ''), CAST(NULL AS STRING))
      ) AS client_request_id,
      COALESCE(
        NULLIF(REGEXP_REPLACE(COALESCE(e.trace, ''), r'^projects/[^/]+/traces/', ''), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.trace_id'), ''),
        NULLIF(JSON_VALUE(e.labels, '$.trace_id'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.httpHeaders."x-goog-agent-platform-observability-label-trace-id".values[0]'), '')
      ) AS trace_id,
      COALESCE(
        NULLIF(e.raw_span_id, ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.span_id'), ''),
        NULLIF(JSON_VALUE(e.labels, '$.span_id'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.httpHeaders."x-goog-agent-platform-observability-label-span-id".values[0]'), ''),
        IF(e.is_native_log AND NULLIF(e.insert_id, '') IS NOT NULL, CONCAT('native:', e.insert_id), CAST(NULL AS STRING))
      ) AS span_id,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.response_id'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$."gen_ai.response.id"'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."gen_ai.response.id"'), '')
      ) AS response_id,
      COALESCE(
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.attempt_index') AS INT64),
        SAFE_CAST(JSON_VALUE(e.labels, '$.attempt_index') AS INT64)
      ) AS raw_attempt_index,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.caller_app_id'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.trace_owner_app_id'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."bq_eval.caller_app_id"'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.httpHeaders."x-goog-agent-platform-observability-label-application".values[0]'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.httpHeaders."x-goog-agent-platform-observability-label-app".values[0]'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.httpHeaders."x-goog-agent-platform-observability-label-apphub-application-id".values[0]'), '')
      ) AS raw_caller_app_id,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.billing_project_id'), ''),
        NULLIF(JSON_VALUE(e.labels, '$.billing_project_id'), ''),
        NULLIF(REGEXP_EXTRACT(COALESCE(e.accounting_resource, ''), r'^projects/([^/]+)$'), ''),
        NULLIF(JSON_VALUE(e.res_labels, '$.project_id'), ''),
        NULLIF(REGEXP_REPLACE(JSON_VALUE(e.res_labels, '$.resource_container'), r'^projects/', ''), '')
      ) AS billing_project_id,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.provider'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."gen_ai.provider.name"'), ''),
        LOWER(NULLIF(TRIM(JSON_VALUE(e.res_labels, '$.publisher')), '')),
        CASE
          WHEN e.has_native_rp OR LOWER(COALESCE(JSON_VALUE(e.res_labels, '$.model_user_id'), '')) LIKE 'claude-%' THEN 'anthropic'
          WHEN e.has_native_gc
            OR LOWER(COALESCE(JSON_VALUE(e.res_labels, '$.model_user_id'), '')) LIKE 'gemini-%'
            OR LOWER(COALESCE(JSON_VALUE(e.res_labels, '$.model_user_id'), '')) LIKE 'text-embedding-%'
            THEN 'google'
          ELSE CAST(NULL AS STRING)
        END
      ) AS provider,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.request_model'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.model'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."gen_ai.request.model"'), ''),
        NULLIF(JSON_VALUE(e.res_labels, '$.model_user_id'), '')
      ) AS request_model,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.response_model'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."gen_ai.response.model"'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.responseModel'), ''),
        IF(
          e.is_native_log
          AND e.raw_grpc_error_code = ''
          AND (e.has_native_gc OR e.has_native_rp OR JSON_VALUE(e.json_payload, '$.trafficType') IS NOT NULL),
          NULLIF(JSON_VALUE(e.res_labels, '$.model_user_id'), ''),
          CAST(NULL AS STRING)
        )
      ) AS response_model,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.upstream_endpoint_location'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."bq_eval.upstream_endpoint_location"'), ''),
        NULLIF(JSON_VALUE(e.res_labels, '$.location'), '')
      ) AS upstream_endpoint_location,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.state_mode'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."bq_eval.state_mode"'), '')
      ) AS state_mode,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.pool_id'), ''),
        NULLIF(JSON_VALUE(e.labels, '$.pool_id'), ''),
        e.accounting_resource
      ) AS pool_id,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.runtime_pool_id'), ''),
        NULLIF(JSON_VALUE(e.labels, '$.runtime_pool_id'), '')
      ) AS raw_runtime_pool_id,
      CASE UPPER(TRIM(COALESCE(e.raw_serving_tier, '')))
        WHEN 'PROVISIONED_THROUGHPUT' THEN 'PROVISIONED_THROUGHPUT'
        WHEN 'ON_DEMAND_PRIORITY' THEN 'PRIORITY'
        WHEN 'PRIORITY' THEN 'PRIORITY'
        WHEN 'ON_DEMAND' THEN 'STANDARD'
        WHEN 'STANDARD' THEN 'STANDARD'
        WHEN 'ON_DEMAND_DEFERRED' THEN 'DEFERRED'
        WHEN 'DEFERRED' THEN 'DEFERRED'
        WHEN 'ON_DEMAND_OFFPEAK' THEN 'OFFPEAK'
        WHEN 'OFFPEAK' THEN 'OFFPEAK'
        WHEN 'ON_DEMAND_FLEX' THEN 'FLEX'
        WHEN 'FLEX' THEN 'FLEX'
        ELSE NULLIF(TRIM(COALESCE(e.raw_serving_tier, '')), '')
      END AS serving_tier,
      CASE
        WHEN e.raw_requested_tier IS NOT NULL THEN
          CASE UPPER(TRIM(e.raw_requested_tier))
            WHEN 'PROVISIONED_THROUGHPUT' THEN 'PROVISIONED_THROUGHPUT'
            WHEN 'DEDICATED' THEN 'PROVISIONED_THROUGHPUT'
            WHEN 'ON_DEMAND_PRIORITY' THEN 'PRIORITY'
            WHEN 'PRIORITY' THEN 'PRIORITY'
            WHEN 'ON_DEMAND' THEN 'STANDARD'
            WHEN 'STANDARD' THEN 'STANDARD'
            WHEN 'ON_DEMAND_DEFERRED' THEN 'DEFERRED'
            WHEN 'DEFERRED' THEN 'DEFERRED'
            WHEN 'ON_DEMAND_OFFPEAK' THEN 'OFFPEAK'
            WHEN 'OFFPEAK' THEN 'OFFPEAK'
            WHEN 'ON_DEMAND_FLEX' THEN 'FLEX'
            WHEN 'FLEX' THEN 'FLEX'
            ELSE NULLIF(UPPER(TRIM(e.raw_requested_tier)), '')
          END
        WHEN e.request_type_header = 'dedicated' THEN 'PROVISIONED_THROUGHPUT'
        WHEN e.request_type_header = 'shared' THEN
          CASE e.shared_request_type_header
            WHEN 'priority' THEN 'PRIORITY'
            WHEN 'deferred' THEN 'DEFERRED'
            WHEN 'offpeak' THEN 'OFFPEAK'
            WHEN 'flex' THEN 'FLEX'
            ELSE 'STANDARD'
          END
        ELSE CAST(NULL AS STRING)
      END AS requested_serving_tier,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.tier_source'), ''),
        NULLIF(JSON_VALUE(e.labels, '$.tier_source'), '')
      ) AS raw_tier_source,
      COALESCE(
        SAFE_CAST(
          COALESCE(
            JSON_VALUE(e.json_payload, '$.server_traffic_type_present'),
            JSON_VALUE(e.labels, '$.server_traffic_type_present')
          ) AS BOOL
        ),
        IF(
          e.is_native_log AND NULLIF(JSON_VALUE(e.json_payload, '$.trafficType'), '') IS NOT NULL,
          TRUE,
          CAST(NULL AS BOOL)
        )
      ) AS server_traffic_type_present,
      COALESCE(
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.http_status_code') AS INT64),
        SAFE_CAST(JSON_VALUE(e.labels, '$."http.response.status_code"') AS INT64),
        CASE e.raw_grpc_error_code
          WHEN '0' THEN 200
          WHEN 'OK' THEN 200
          WHEN '1' THEN 499
          WHEN 'CANCELLED' THEN 499
          WHEN '2' THEN 500
          WHEN 'UNKNOWN' THEN 500
          WHEN '3' THEN 400
          WHEN 'INVALID_ARGUMENT' THEN 400
          WHEN '4' THEN 504
          WHEN 'DEADLINE_EXCEEDED' THEN 504
          WHEN '5' THEN 404
          WHEN 'NOT_FOUND' THEN 404
          WHEN '6' THEN 409
          WHEN 'ALREADY_EXISTS' THEN 409
          WHEN '7' THEN 403
          WHEN 'PERMISSION_DENIED' THEN 403
          WHEN '8' THEN 429
          WHEN 'RESOURCE_EXHAUSTED' THEN 429
          WHEN '9' THEN 400
          WHEN 'FAILED_PRECONDITION' THEN 400
          WHEN '10' THEN 409
          WHEN 'ABORTED' THEN 409
          WHEN '11' THEN 400
          WHEN 'OUT_OF_RANGE' THEN 400
          WHEN '12' THEN 501
          WHEN 'UNIMPLEMENTED' THEN 501
          WHEN '13' THEN 500
          WHEN 'INTERNAL' THEN 500
          WHEN '14' THEN 503
          WHEN 'UNAVAILABLE' THEN 503
          WHEN '15' THEN 500
          WHEN 'DATA_LOSS' THEN 500
          WHEN '16' THEN 401
          WHEN 'UNAUTHENTICATED' THEN 401
          ELSE IF(
            e.is_native_log
            AND e.raw_grpc_error_code = ''
            AND (
              e.has_native_gc
              OR e.has_native_rp
              OR JSON_VALUE(e.json_payload, '$.trafficType') IS NOT NULL
              OR JSON_VALUE(e.json_payload, '$.method') IS NOT NULL
            ),
            200,
            CAST(NULL AS INT64)
          )
        END
      ) AS http_status_code,
      e.error_reason,
      -- Claude `rawPredictDetails.usageMetadata.input_tokens` is exclusive of cache read/write tokens; convert to inclusive.
      COALESCE(
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.input_tokens') AS INT64),
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.generateContentDetails.usageMetadata.promptTokenCount') AS INT64),
        IF(
          e.has_native_rp AND (
            JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.input_tokens') IS NOT NULL
            OR JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_read_input_tokens') IS NOT NULL
            OR JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_creation_input_tokens') IS NOT NULL
            OR JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_creation.ephemeral_5m_input_tokens') IS NOT NULL
            OR JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_creation.ephemeral_1h_input_tokens') IS NOT NULL
          ),
          COALESCE(SAFE_CAST(JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.input_tokens') AS INT64), 0)
          + COALESCE(SAFE_CAST(JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_read_input_tokens') AS INT64), 0)
          + COALESCE(
            SAFE_CAST(JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_creation_input_tokens') AS INT64),
            COALESCE(SAFE_CAST(JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_creation.ephemeral_5m_input_tokens') AS INT64), 0)
            + COALESCE(SAFE_CAST(JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_creation.ephemeral_1h_input_tokens') AS INT64), 0)
          ),
          CAST(NULL AS INT64)
        )
      ) AS input_tokens,
      COALESCE(
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.output_tokens') AS INT64),
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.generateContentDetails.usageMetadata.candidatesTokenCount') AS INT64),
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.output_tokens') AS INT64)
      ) AS output_tokens,
      COALESCE(
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.cache_read_tokens') AS INT64),
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.cached_input_tokens') AS INT64),
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.generateContentDetails.usageMetadata.cachedContentTokenCount') AS INT64),
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_read_input_tokens') AS INT64)
      ) AS cache_read_tokens,
      COALESCE(
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.cache_write_5m_tokens') AS INT64),
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.generateContentDetails.usageMetadata.cacheWriteTokenCount') AS INT64),
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.generateContentDetails.usageMetadata.cachedContentWriteTokenCount') AS INT64),
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_creation.ephemeral_5m_input_tokens') AS INT64),
        IF(
          JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_creation_input_tokens') IS NOT NULL,
          GREATEST(
            0,
            COALESCE(SAFE_CAST(JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_creation_input_tokens') AS INT64), 0)
            - COALESCE(SAFE_CAST(JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_creation.ephemeral_1h_input_tokens') AS INT64), 0)
          ),
          CAST(NULL AS INT64)
        )
      ) AS cache_write_5m_tokens,
      COALESCE(
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.cache_write_1h_tokens') AS INT64),
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.rawPredictDetails.usageMetadata.cache_creation.ephemeral_1h_input_tokens') AS INT64)
      ) AS cache_write_1h_tokens,
      COALESCE(
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.reasoning_tokens') AS INT64),
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.thinking_tokens') AS INT64),
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.generateContentDetails.usageMetadata.thoughtsTokenCount') AS INT64)
      ) AS reasoning_tokens,
      COALESCE(
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.weighted_burndown_units') AS FLOAT64),
        IF(
          (
            JSON_VALUE(e.json_payload, '$.provisionedThroughput.ptChargedInputTokenCount') IS NOT NULL
            OR JSON_VALUE(e.json_payload, '$.provisionedThroughput.ptChargedOutputTokenCount') IS NOT NULL
          )
          AND (
            COALESCE(SAFE_CAST(JSON_VALUE(e.json_payload, '$.provisionedThroughput.ptChargedInputTokenCount') AS FLOAT64), 0.0)
            + COALESCE(SAFE_CAST(JSON_VALUE(e.json_payload, '$.provisionedThroughput.ptChargedOutputTokenCount') AS FLOAT64), 0.0)
          ) > 0.0,
          COALESCE(SAFE_CAST(JSON_VALUE(e.json_payload, '$.provisionedThroughput.ptChargedInputTokenCount') AS FLOAT64), 0.0)
          + COALESCE(SAFE_CAST(JSON_VALUE(e.json_payload, '$.provisionedThroughput.ptChargedOutputTokenCount') AS FLOAT64), 0.0),
          CAST(NULL AS FLOAT64)
        )
      ) AS weighted_burndown_units,
      SAFE_CAST(JSON_VALUE(e.json_payload, '$.ttft_ms') AS FLOAT64) AS ttft_ms,
      COALESCE(
        SAFE_CAST(JSON_VALUE(e.json_payload, '$.latency_ms') AS FLOAT64),
        IF(
          REGEXP_CONTAINS(COALESCE(JSON_VALUE(e.json_payload, '$.requestDuration'), ''), r'^\d+(?:\.\d+)?s$'),
          SAFE_CAST(REGEXP_REPLACE(JSON_VALUE(e.json_payload, '$.requestDuration'), r's$', '') AS FLOAT64) * 1000.0,
          CAST(NULL AS FLOAT64)
        )
      ) AS latency_ms,
      SAFE_CAST(
        COALESCE(
          JSON_VALUE(e.json_payload, '$.thought_signature_present'),
          JSON_VALUE(e.labels, '$."bq_eval.thought_signature_present"')
        ) AS BOOL
      ) AS thought_signature_present,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.traffic_type'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."bq_eval.traffic_type"'), ''),
        NULLIF(JSON_VALUE(e.json_payload, '$.httpHeaders."x-goog-agent-platform-observability-label-traffic-type".values[0]'), '')
      ) AS traffic_type,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.trigger_principal'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."bq_eval.trigger_principal"'), '')
      ) AS trigger_principal,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.agent_principal'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."bq_eval.agent_principal"'), '')
      ) AS agent_principal,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.auth_method'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."bq_eval.auth_method"'), '')
      ) AS auth_method,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.issuer'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."bq_eval.auth_issuer"'), '')
      ) AS issuer,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.aud'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."bq_eval.auth_audience"'), '')
      ) AS aud,
      COALESCE(
        NULLIF(JSON_VALUE(e.json_payload, '$.delegation_chain_hash'), ''),
        NULLIF(JSON_VALUE(e.labels, '$."bq_eval.delegation_chain_hash"'), '')
      ) AS delegation_chain_hash,
      JSON_STRIP_NULLS(
        JSON_OBJECT(
          'service_name', COALESCE(JSON_VALUE(e.otel, '$.resource.attributes."service.name"'), JSON_VALUE(e.json_payload, '$.gateway_service_name')),
          'telemetry_environment', COALESCE(JSON_VALUE(e.otel, '$.resource.attributes."deployment.environment.name"'), JSON_VALUE(e.otel, '$.resource.attributes."deployment.environment"')),
          'cloud_provider', JSON_VALUE(e.otel, '$.resource.attributes."cloud.provider"'),
          'cloud_region', COALESCE(JSON_VALUE(e.otel, '$.resource.attributes."cloud.region"'), JSON_VALUE(e.res_labels, '$.location')),
          'prompt_name', JSON_VALUE(e.labels, '$."gen_ai.prompt.name"'),
          'prompt_version', JSON_VALUE(e.labels, '$."gen_ai.prompt.version"'),
          'request_type_header', e.request_type_header,
          'shared_request_type_header', e.shared_request_type_header,
          'accounting_resource', e.accounting_resource
        )
      ) AS open_labels
    FROM extracted_headers AS e
  ),
  deduped_attempts AS (
    SELECT
      r.*,
      ROW_NUMBER() OVER (
        PARTITION BY
          r.client_request_id,
          r.span_id,
          COALESCE(
            CONCAT('idx:', CAST(r.raw_attempt_index AS STRING)),
            CONCAT(
              'unidx:',
              COALESCE(
                NULLIF(r.response_id, ''),
                NULLIF(r.insert_id, ''),
                FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', r.request_time)
              )
            )
          )
        ORDER BY r.receive_timestamp DESC, r.log_timestamp DESC, r.request_time DESC, COALESCE(r.insert_id, '') DESC
      ) AS attempt_rn
    FROM raw_logs AS r
    WHERE r.client_request_id IS NOT NULL
      AND r.span_id IS NOT NULL
  ),
  deduped AS (
    SELECT *
    FROM (
      SELECT
        d.*,
        COALESCE(
          d.raw_attempt_index,
          COALESCE(MAX(d.raw_attempt_index) OVER (PARTITION BY d.client_request_id, d.span_id), 0)
          + SUM(CASE WHEN d.raw_attempt_index IS NULL THEN 1 ELSE 0 END) OVER (
            PARTITION BY d.client_request_id, d.span_id
            ORDER BY d.request_time ASC, d.receive_timestamp ASC, COALESCE(d.response_id, d.insert_id, '') ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          )
        ) AS attempt_index,
        MIN(d.request_time) OVER (PARTITION BY d.client_request_id, d.span_id) AS call_first_request_time
      FROM deduped_attempts AS d
      WHERE d.attempt_rn = 1
    )
    WHERE call_first_request_time >= from_time
      AND call_first_request_time < to_time
  ),
  with_app AS (
    SELECT
      d.*,
      ar.app_id AS resolved_app_id,
      ROW_NUMBER() OVER (
        PARTITION BY d.client_request_id, d.span_id, d.attempt_index
        ORDER BY ar.effective_from DESC, ar.app_id ASC, COALESCE(ar.apphub_application_id, '') ASC, COALESCE(ar.service_name, '') ASC
      ) AS app_rn
    FROM deduped AS d
    LEFT JOIN `${PROJECT_ID}.${SILVER_REF_DATASET}.app_registry` AS ar
      ON d.raw_caller_app_id IS NOT NULL
      AND (ar.app_id = d.raw_caller_app_id OR ar.apphub_application_id = d.raw_caller_app_id)
      AND ar.effective_from <= d.request_time
      AND (ar.effective_to IS NULL OR d.request_time < ar.effective_to)
  ),
  with_pool AS (
    SELECT
      a.*,
      cp.runtime_pool_id AS pool_runtime_id,
      cp.emits_traffic_type AS pool_emits_traffic_type,
      cp.supports_priority_paygo AS pool_supports_spillover,
      ROW_NUMBER() OVER (
        PARTITION BY a.client_request_id, a.span_id, a.attempt_index
        ORDER BY cp.effective_from DESC, cp.order_id ASC
      ) AS pool_rn
    FROM with_app AS a
    LEFT JOIN `${PROJECT_ID}.${SILVER_REF_DATASET}.capacity_pools` AS cp
      ON (
        (a.pool_id IS NOT NULL AND (cp.pool_id = a.pool_id OR cp.order_id = a.pool_id OR cp.scope_key = a.pool_id))
        OR (a.pool_id IS NULL AND a.raw_runtime_pool_id IS NOT NULL AND cp.runtime_pool_id = a.raw_runtime_pool_id)
      )
      AND cp.effective_from <= a.request_time
      AND (cp.effective_to IS NULL OR a.request_time < cp.effective_to)
    WHERE a.app_rn = 1
  )
  SELECT
    p.client_request_id,
    p.trace_id,
    p.span_id,
    p.response_id,
    p.attempt_index,
    p.request_time,
    p.resolved_app_id AS trace_owner_app_id,
    p.billing_project_id,
    p.provider,
    p.request_model,
    p.response_model,
    p.upstream_endpoint_location,
    p.state_mode,
    p.pool_id,
    COALESCE(p.raw_runtime_pool_id, p.pool_runtime_id) AS runtime_pool_id,
    p.serving_tier,
    p.requested_serving_tier,
    CASE
      WHEN p.pool_emits_traffic_type IS FALSE AND COALESCE(p.server_traffic_type_present, FALSE) IS FALSE THEN
        CASE
          WHEN COALESCE(p.pool_supports_spillover, TRUE) IS TRUE THEN 'inferred_ambiguous'
          ELSE 'inferred'
        END
      WHEN p.raw_tier_source IN ('server', 'inferred', 'inferred_ambiguous') THEN p.raw_tier_source
      WHEN p.server_traffic_type_present IS TRUE THEN 'server'
      ELSE 'inferred_ambiguous'
    END AS tier_source,
    p.http_status_code,
    p.error_reason,
    CASE
      WHEN p.http_status_code != 429 OR p.http_status_code IS NULL THEN CAST(NULL AS STRING)
      WHEN REGEXP_CONTAINS(UPPER(COALESCE(p.error_reason, '')), r'CAPACITY|CONTENTION|OVERLOAD|INSUFFICIENT_CAPACITY') THEN 'capacity_contention'
      WHEN REGEXP_CONTAINS(UPPER(COALESCE(p.error_reason, '')), r'RATE_LIMIT|QUOTA|TPM_LIMIT|RPM_LIMIT|LIMIT_EXCEEDED') THEN 'rate_limit_exceeded'
      ELSE CAST(NULL AS STRING)
    END AS throttle_cause,
    p.input_tokens,
    p.output_tokens,
    p.cache_read_tokens,
    p.cache_write_5m_tokens,
    p.cache_write_1h_tokens,
    p.reasoning_tokens,
    p.weighted_burndown_units,
    p.ttft_ms,
    p.latency_ms,
    p.thought_signature_present,
    p.traffic_type,
    CASE
      WHEN p.traffic_type IS NULL THEN CAST(NULL AS BOOL)
      ELSE TRUE
    END AS traffic_type_attested,
    p.trigger_principal,
    p.agent_principal,
    p.auth_method,
    p.issuer,
    p.aud,
    p.delegation_chain_hash,
    CASE
      WHEN TO_JSON_STRING(p.open_labels) = '{}' THEN CAST(NULL AS JSON)
      ELSE p.open_labels
    END AS labels
  FROM with_pool AS p
  WHERE p.pool_rn = 1
);
