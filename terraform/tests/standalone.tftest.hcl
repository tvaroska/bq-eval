# Credential-free plan-time verification of standalone cold-project defaults (create_* = true).

mock_provider "google" {}
mock_provider "google-beta" {}
mock_provider "time" {}

run "standalone_cold_project_defaults" {
  command = plan

  variables {
    project_id = "demo-bq-eval-cold"
    region     = "us-central1"
  }

  assert {
    condition     = length(google_storage_bucket.shared) == 1 && length(data.google_storage_bucket.shared) == 0
    error_message = "Standalone mode must create 1 shared GCS bucket and 0 data lookups."
  }

  assert {
    condition     = length(google_storage_bucket.gold_worm_archive) == 1 && google_storage_bucket.gold_worm_archive[0].retention_policy[0].retention_period == 31536000 && google_storage_bucket.gold_worm_archive[0].retention_policy[0].is_locked == false
    error_message = "Standalone mode must provision the PII-free Gold WORM bucket with 365d retention and opt-in lock."
  }

  assert {
    condition     = length(google_bigquery_dataset.agent_eval) == 1 && length(data.google_bigquery_dataset.agent_eval) == 0
    error_message = "Standalone mode must create 1 agent_eval dataset and 0 data lookups."
  }

  assert {
    condition     = length(google_bigquery_connection.vertex_ai) == 1
    error_message = "Standalone mode must create 1 Vertex AI Cloud Resource connection."
  }

  assert {
    condition = (
      google_storage_bucket.shared[0].name == "demo-bq-eval-cold"
      && google_storage_bucket.shared[0].uniform_bucket_level_access == true
      && google_storage_bucket.shared[0].public_access_prevention == "enforced"
      && google_storage_bucket.shared[0].labels["power_policy"] == "hibernate"
    )
    error_message = "Shared bucket must enforce UBLA, PAP, project-id naming, and power_policy label."
  }

  assert {
    condition     = output.shape3_source_uri == "gs://demo-bq-eval-cold/bq-eval/shape3/*"
    error_message = "Shape-3 BigLake table must point to gs://<project_id>/bq-eval/shape3/*."
  }

  assert {
    condition     = google_storage_bucket_iam_member.biglake_viewer[0].condition[0].expression == "resource.name.startsWith(\"projects/_/buckets/demo-bq-eval-cold/objects/bq-eval/\")"
    error_message = "BigLake viewer IAM binding must be prefix-scoped via CEL condition."
  }

  assert {
    condition     = google_bigquery_data_transfer_config.daily_quota_guarded_judge[0].disabled == true && output.scheduled_judge_disabled == true
    error_message = "Scheduled judge query must pause automatically under power_policy = hibernate."
  }

  assert {
    condition     = google_storage_bucket.shared[0].force_destroy == false && google_bigquery_table.shape3_payloads[0].deletion_protection == true
    error_message = "Standalone defaults must enable deletion_protection = true (S-24)."
  }

  assert {
    condition     = length(google_bigquery_dataset.silver) == 4 && length(google_bigquery_dataset.workflow_events_landing) == 0 && length(google_bigquery_table.shape3_payloads) == 1 && length(time_sleep.biglake_iam_propagation) == 1 && time_sleep.biglake_iam_propagation[0].create_duration == "30s"
    error_message = "Standalone mode must provision 4 Silver datasets, 0 extra event landing datasets by default, 30s BigLake IAM propagation wait, and Hive BigLake shape3_payloads."
  }

  assert {
    condition     = google_logging_project_bucket_config.default_analytics[0].retention_days == null && google_logging_project_bucket_config.default_analytics[0].location == "us-central1" && google_logging_project_bucket_config.default_analytics[0].bucket_id == "bq_eval_logs" && google_logging_linked_dataset.obs_logs[0].location == "us-central1"
    error_message = "Regional log analytics bucket must use alphanumeric bucket_id (bq_eval_logs), opt-in retention_days, and inherit var.region."
  }
}

run "standalone_scale_to_zero_disables_scheduled_judge" {
  command = plan

  variables {
    project_id   = "demo-bq-eval-s2z"
    power_policy = "scale-to-zero"
  }

  assert {
    condition     = google_bigquery_data_transfer_config.daily_quota_guarded_judge[0].disabled == true && output.scheduled_judge_disabled == true
    error_message = "Scheduled judge query must pause automatically under power_policy = scale-to-zero (S-24)."
  }
}

run "standalone_active_enables_scheduled_judge_cmek_and_rtbf_kms" {
  command = plan

  variables {
    project_id              = "demo-bq-eval-active"
    power_policy            = "active"
    kms_key_name            = "projects/demo-bq-eval-active/locations/us/keyRings/bq/cryptoKeys/silver"
    create_rtbf_kms_keyring = true
  }

  assert {
    condition     = google_bigquery_data_transfer_config.daily_quota_guarded_judge[0].disabled == false && output.scheduled_judge_disabled == false
    error_message = "Scheduled judge query must activate when power_policy = active."
  }

  assert {
    condition = (
      google_bigquery_dataset.silver["restricted"].default_encryption_configuration[0].kms_key_name == "projects/demo-bq-eval-active/locations/us/keyRings/bq/cryptoKeys/silver"
      && google_storage_bucket.gold_worm_archive[0].encryption[0].default_kms_key_name == "projects/demo-bq-eval-active/locations/us/keyRings/bq/cryptoKeys/silver"
      && length(google_kms_crypto_key.rtbf_subject_dek_template) == 1
    )
    error_message = "Silver/WORM resources must apply CMEK and opt-in RTBF KMS keyring when enabled."
  }
}

run "reject_empty_payload_prefix" {
  command = plan

  variables {
    project_id     = "demo-bq-eval-bad1"
    payload_prefix = ""
  }

  expect_failures = [var.payload_prefix]
}

run "reject_invalid_judge_canary_pct" {
  command = plan

  variables {
    project_id              = "demo-bq-eval-bad2"
    judge_canary_sample_pct = 0
  }

  expect_failures = [var.judge_canary_sample_pct]
}

run "reject_invalid_judge_thinking_level" {
  command = plan

  variables {
    project_id           = "demo-bq-eval-bad3"
    judge_thinking_level = "EXTREME"
  }

  expect_failures = [var.judge_thinking_level]
}

run "reject_invalid_judge_max_output_tokens" {
  command = plan

  variables {
    project_id              = "demo-bq-eval-bad4"
    judge_max_output_tokens = 0
  }

  expect_failures = [var.judge_max_output_tokens]
}

run "standalone_disjoint_shape3_prefix_and_worm_retention" {
  command = plan

  variables {
    project_id                      = "demo-bq-eval-s3"
    silver_shape3_prefix            = "shape3/"
    enable_payload_lifecycle_delete = false
  }

  assert {
    condition = (
      strcontains(google_storage_bucket_iam_member.biglake_viewer[0].condition[0].expression, "objects/bq-eval/")
      && strcontains(google_storage_bucket_iam_member.biglake_viewer[0].condition[0].expression, "objects/shape3/")
    )
    error_message = "BigLake viewer CEL condition must cover both payload_prefix and disjoint silver_shape3_prefix."
  }

  assert {
    condition     = length(google_storage_bucket.shared[0].lifecycle_rule) == 0 && length(google_storage_bucket.gold_worm_archive[0].lifecycle_rule) == 0
    error_message = "WORM and payload buckets must omit Delete lifecycle rules when disabled."
  }
}

run "reject_invalid_iam_propagation_wait_duration" {
  command = plan

  variables {
    project_id                    = "demo-bq-eval-bad5"
    iam_propagation_wait_duration = "forever"
  }

  expect_failures = [var.iam_propagation_wait_duration]
}

run "standalone_parquet_shape3_manual_cache_and_gold_internal" {
  command = plan

  variables {
    project_id           = "demo-bq-eval-parq"
    silver_shape3_format = "PARQUET"
  }

  assert {
    condition = (
      google_bigquery_table.shape3_payloads[0].external_data_configuration[0].metadata_cache_mode == "MANUAL"
      && google_bigquery_table.shape3_payloads[0].max_staleness == "0-0 0 0:30:0"
      && length(google_bigquery_dataset.agent_eval_internal) == 1
      && length(google_bigquery_dataset.agent_eval_handoff) == 1
      && output.eval_internal_dataset_id == "agent_eval_internal"
      && output.eval_handoff_dataset_id == "agent_eval_handoff"
    )
    error_message = "Parquet Shape-3 must default to MANUAL metadata cache (30m staleness) and provision agent_eval_internal and agent_eval_handoff."
  }
}

run "standalone_regulated_prod_locks_worm_and_schedules_split_sa_staging" {
  command = plan

  variables {
    project_id                               = "demo-bq-eval-regprod"
    deployment_profile                       = "regulated_prod"
    power_policy                             = "active"
    kms_key_name                             = "projects/demo-bq-eval-regprod/locations/us/keyRings/bq/cryptoKeys/multi-region-bq"
    storage_kms_key_name                     = "projects/demo-bq-eval-regprod/locations/us-central1/keyRings/gcs/cryptoKeys/regional-gcs"
    open_staging_service_account_email       = "open-staging@demo-bq-eval-regprod.iam.gserviceaccount.com"
    restricted_staging_service_account_email = "restricted-staging@demo-bq-eval-regprod.iam.gserviceaccount.com"
    hub_project_id                           = "demo-bq-eval-hub"
    handoff_transfer_service_account_email   = "handoff-xfer@demo-bq-eval-hub.iam.gserviceaccount.com"
  }

  assert {
    condition = (
      google_storage_bucket.gold_worm_archive[0].retention_policy[0].is_locked == true
      && length(google_kms_crypto_key.rtbf_subject_dek_template) == 1
      && google_bigquery_dataset.agent_eval[0].default_encryption_configuration[0].kms_key_name == "projects/demo-bq-eval-regprod/locations/us/keyRings/bq/cryptoKeys/multi-region-bq"
      && google_bigquery_dataset.agent_eval_handoff[0].default_encryption_configuration[0].kms_key_name == "projects/demo-bq-eval-regprod/locations/us/keyRings/bq/cryptoKeys/multi-region-bq"
      && google_storage_bucket.gold_worm_archive[0].encryption[0].default_kms_key_name == "projects/demo-bq-eval-regprod/locations/us-central1/keyRings/gcs/cryptoKeys/regional-gcs"
    )
    error_message = "regulated_prod profile must lock WORM retention, provision RTBF KMS DEKs, and allow separate multi-region BQ vs regional GCS CMEK keys."
  }

  assert {
    condition = (
      google_bigquery_data_transfer_config.refresh_gold_open_staging[0].disabled == false
      && google_bigquery_data_transfer_config.refresh_gold_restricted_staging[0].disabled == false
      && google_bigquery_data_transfer_config.refresh_gold_open_staging[0].service_account_name == "open-staging@demo-bq-eval-regprod.iam.gserviceaccount.com"
      && google_bigquery_data_transfer_config.refresh_gold_restricted_staging[0].service_account_name == "restricted-staging@demo-bq-eval-regprod.iam.gserviceaccount.com"
      && length(google_bigquery_data_transfer_config.hub_handoff_transfer) == 1
      && google_bigquery_data_transfer_config.hub_handoff_transfer[0].disabled == false
      && google_bigquery_data_transfer_config.hub_handoff_transfer[0].project == "demo-bq-eval-hub"
      && google_bigquery_data_transfer_config.hub_handoff_transfer[0].service_account_name == "handoff-xfer@demo-bq-eval-hub.iam.gserviceaccount.com"
      && output.scheduled_staging_disabled == false
      && output.scheduled_handoff_transfer_disabled == false
      && strcontains(google_bigquery_data_transfer_config.refresh_gold_restricted_staging[0].params["query"], "gold_handoff_staging_runs")
      && strcontains(google_bigquery_data_transfer_config.hub_handoff_transfer[0].params["query"], "v_wm_from")
      && strcontains(google_bigquery_data_transfer_config.hub_handoff_transfer[0].params["query"], "gold_handoff_tombstones")
      && strcontains(google_bigquery_data_transfer_config.hub_handoff_transfer[0].params["query"], "gold_handoff_open_waterfall")
      && strcontains(google_bigquery_data_transfer_config.hub_handoff_transfer[0].params["query"], "gold_handoff_app_registry")
    )
    error_message = "Active regulated_prod profile must enable Split-SA staging and single-template watermark Hub hand-off transfer schedules."
  }

  assert {
    condition = (
      strcontains(google_bigquery_data_transfer_config.hub_handoff_transfer[0].params["query"], "demo-bq-eval-regprod.agent_eval_handoff.gold_handoff_eval_verdicts")
      && strcontains(google_bigquery_data_transfer_config.hub_handoff_transfer[0].params["query"], "demo-bq-eval-regprod.agent_eval_handoff.gold_handoff_workload_thresholds")
      && strcontains(google_bigquery_data_transfer_config.hub_handoff_transfer[0].params["query"], "SELECT MIN(writer_ts)")
      && strcontains(google_bigquery_data_transfer_config.hub_handoff_transfer[0].params["query"], "GREATEST(")
      && !strcontains(google_bigquery_data_transfer_config.hub_handoff_transfer[0].params["query"], "demo-bq-eval-regprod.agent_eval.")
      && !strcontains(google_bigquery_data_transfer_config.hub_handoff_transfer[0].params["query"], "demo-bq-eval-regprod.silver_ref.")
      && !strcontains(google_bigquery_data_transfer_config.hub_handoff_transfer[0].params["query"], "demo-bq-eval-regprod.silver_open.")
    )
    error_message = "The Hub transfer query must read the regional hand-off dataset only and compute the low-water watermark across open and restricted writers."
  }
}

run "standalone_isolated_event_landing_and_hub_health_settings" {
  command = plan

  variables {
    project_id                          = "demo-bq-eval-land"
    workflow_events_sor_dataset_id      = "events_sor"
    workflow_events_platform_dataset_id = "events_platform"
    workflow_events_app_dataset_id      = "events_app"
    handoff_staleness_minutes           = 90
    hub_expected_regions                = ["us-central1", "europe-west1"]
  }

  assert {
    condition = (
      length(google_bigquery_dataset.silver) == 4
      && length(google_bigquery_dataset.workflow_events_landing) == 3
      && output.workflow_events_dataset_ids["sor"] == "events_sor"
      && output.workflow_events_dataset_ids["platform"] == "events_platform"
      && output.workflow_events_dataset_ids["app"] == "events_app"
      && output.handoff_staleness_minutes == 90
      && length(output.hub_expected_regions) == 2
    )
    error_message = "Separate workflow_events_* dataset settings must provision 3 dedicated landing datasets and expose health settings."
  }
}

run "reject_invalid_hub_expected_regions" {
  command = plan

  variables {
    project_id           = "demo-bq-eval-bad6"
    hub_expected_regions = ["bad region!"]
  }

  expect_failures = [var.hub_expected_regions]
}

run "reject_regulated_prod_without_kms" {
  command = plan

  variables {
    project_id         = "demo-bq-eval-bad7"
    deployment_profile = "regulated_prod"
  }

  expect_failures = [
    google_storage_bucket.shared,
    google_storage_bucket.gold_worm_archive,
    google_bigquery_dataset.agent_eval,
    google_bigquery_dataset.agent_eval_internal,
    google_bigquery_dataset.agent_eval_handoff,
    google_bigquery_dataset.silver,
  ]
}

run "standalone_provisions_dedicated_least_privilege_sas_by_default" {
  command = plan

  variables {
    project_id     = "demo-bq-eval-iam"
    region         = "us-central1"
    hub_project_id = "demo-bq-eval-hub"
  }

  assert {
    condition = (
      length(google_service_account.open_staging) == 1
      && length(google_service_account.restricted_staging) == 1
      && length(google_service_account.judge) == 1
      && length(google_service_account.handoff_transfer) == 1
      && google_service_account.handoff_transfer[0].project == "demo-bq-eval-hub"
    )
    error_message = "Standalone mode with hub_project_id must provision 4 dedicated service accounts (Open, Restricted, Judge, Hub Transfer)."
  }

  assert {
    condition = (
      length(google_bigquery_dataset_iam_member.open_staging_viewer) == 2
      && !contains(keys(google_bigquery_dataset_iam_member.open_staging_viewer), "silver_restricted")
      && !contains(keys(google_bigquery_dataset_iam_member.open_staging_viewer), "silver_internal")
      && length(google_bigquery_dataset_iam_member.open_staging_editor) == 2
      && !contains(keys(google_bigquery_dataset_iam_member.open_staging_editor), "eval_internal")
      && contains(keys(google_bigquery_dataset_iam_member.restricted_staging_viewer), "eval")
      && length(google_bigquery_dataset_iam_member.handoff_transfer_regional_viewer) == 1
      && google_bigquery_dataset_iam_member.handoff_transfer_regional_viewer[0].dataset_id == "agent_eval_handoff"
      && length(google_bigquery_connection_iam_member.judge_connection_user) == 1
    )
    error_message = "Open SA must have zero restricted grants, Restricted SA must read agent_eval for staging/WORM, Hub transfer SA must read agent_eval_handoff only, and Judge SA must bind connectionUser."
  }
}

run "regulated_prod_enables_audit_logs_authorized_views_and_vpc_sc_perimeter" {
  command = plan

  variables {
    project_id                           = "demo-bq-eval-sec"
    project_number                       = "123456789012"
    deployment_profile                   = "regulated_prod"
    power_policy                         = "active"
    kms_key_name                         = "projects/demo-bq-eval-sec/locations/us/keyRings/bq/cryptoKeys/bq"
    storage_kms_key_name                 = "projects/demo-bq-eval-sec/locations/us-central1/keyRings/gcs/cryptoKeys/gcs"
    hub_project_id                       = "demo-bq-eval-hub"
    manage_authorized_views              = true
    enable_vpc_sc_perimeter              = true
    vpc_sc_access_policy_id              = "987654321098"
    vpc_sc_dry_run                       = false
    vpc_sc_egress_target_project_numbers = ["210987654321"]
    workflow_events_sor_writer_members   = ["serviceAccount:sor-writer@demo-bq-eval-sec.iam.gserviceaccount.com"]
    eval_reader_members                  = ["group:finops@example.com"]
  }

  assert {
    condition = (
      length(google_project_iam_audit_config.data_access) == 3
      && length(output.data_access_audit_log_services) == 3
      && length(google_bigquery_dataset_access.gold_internal_authorized_views) == 5
      && length(google_bigquery_dataset_access.silver_internal_authorized_views) == 3
      && length(google_bigquery_dataset_iam_member.workflow_events_sor_writers) == 1
      && length(google_bigquery_dataset_iam_member.eval_readers) == 1
    )
    error_message = "regulated_prod must enable Data Access audit logs across 3 services and wire opt-in authorized views and reader/writer bindings."
  }

  assert {
    condition = (
      length(google_access_context_manager_service_perimeter.bq_eval) == 1
      && google_access_context_manager_service_perimeter.bq_eval[0].use_explicit_dry_run_spec == false
      && output.vpc_sc_perimeter_name == "accessPolicies/987654321098/servicePerimeters/bq_eval_perimeter"
    )
    error_message = "Opt-in enforced VPC-SC perimeter must target projects/project_number under vpc_sc_access_policy_id."
  }
}

run "reject_regulated_prod_without_service_accounts" {
  command = plan

  variables {
    project_id              = "demo-bq-eval-nosa"
    deployment_profile      = "regulated_prod"
    kms_key_name            = "projects/demo-bq-eval-nosa/locations/us/keyRings/bq/cryptoKeys/bq"
    storage_kms_key_name    = "projects/demo-bq-eval-nosa/locations/us-central1/keyRings/gcs/cryptoKeys/gcs"
    hub_project_id          = "demo-bq-eval-hub"
    create_service_accounts = false
  }

  expect_failures = [
    google_bigquery_data_transfer_config.daily_quota_guarded_judge,
    google_bigquery_data_transfer_config.refresh_gold_open_staging,
    google_bigquery_data_transfer_config.refresh_gold_restricted_staging,
    google_bigquery_data_transfer_config.hub_handoff_transfer,
  ]
}

run "reject_vpc_sc_without_policy_or_project_number" {
  command = plan

  variables {
    project_id              = "demo-bq-eval-novpc"
    enable_vpc_sc_perimeter = true
  }

  expect_failures = [
    google_access_context_manager_service_perimeter.bq_eval,
  ]
}

run "reject_underscore_log_bucket_id_in_regional_location" {
  command = plan

  variables {
    project_id    = "demo-bq-eval-badlog"
    region        = "us-central1"
    log_bucket_id = "_Default"
  }

  expect_failures = [
    google_logging_project_bucket_config.default_analytics,
  ]
}

run "worm_archiver_rtbf_subject_deks_and_scheduled_query_slot_reservation" {
  command = plan

  variables {
    project_id                                      = "demo-bq-eval-worm"
    deployment_profile                              = "regulated_prod"
    power_policy                                    = "active"
    kms_key_name                                    = "projects/demo-bq-eval-worm/locations/us/keyRings/bq/cryptoKeys/bq"
    storage_kms_key_name                            = "projects/demo-bq-eval-worm/locations/us-central1/keyRings/gcs/cryptoKeys/gcs"
    enable_scheduled_worm_archive                   = true
    rtbf_subject_ids                                = ["subj-alpha", "subj-beta"]
    enable_scheduled_query_slot_reservation         = true
    scheduled_query_reservation_autoscale_max_slots = 100
    scheduled_query_reservation_assignee_project_id = "demo-bq-eval-sched-runner"
  }

  assert {
    condition = (
      length(google_bigquery_data_transfer_config.worm_snapshot_archive) == 1
      && google_bigquery_data_transfer_config.worm_snapshot_archive[0].disabled == false
      && google_bigquery_data_transfer_config.worm_snapshot_archive[0].destination_dataset_id == null
      && output.scheduled_worm_archive_disabled == false
      && strcontains(google_bigquery_data_transfer_config.worm_snapshot_archive[0].params["query"], "EXPORT DATA OPTIONS")
      && strcontains(google_bigquery_data_transfer_config.worm_snapshot_archive[0].params["query"], "v_gold_worm_snapshot_candidates")
      && strcontains(google_bigquery_data_transfer_config.worm_snapshot_archive[0].params["query"], "overwrite=false")
      && strcontains(google_bigquery_data_transfer_config.worm_snapshot_archive[0].params["query"], "WHERE DATE(snapshot_time) = DATE_SUB(CURRENT_DATE('UTC'), INTERVAL 1 DAY)")
      && length(google_storage_bucket_iam_member.worm_archiver_creator) == 1
      && google_storage_bucket_iam_member.worm_archiver_creator[0].role == "roles/storage.objectCreator"
      && contains(keys(google_bigquery_dataset_iam_member.restricted_staging_viewer), "eval")
    )
    error_message = "Scheduled WORM archiver must export previous UTC day from v_gold_worm_snapshot_candidates with overwrite=false, read-only agent_eval IAM, and create-only GCS IAM."
  }

  assert {
    condition = (
      length(google_kms_crypto_key.rtbf_subject_deks) == 2
      && output.rtbf_subject_dek_names["subj-alpha"] == "subject-dek-subj-alpha"
      && output.rtbf_subject_dek_names["subj-beta"] == "subject-dek-subj-beta"
      && google_kms_crypto_key.rtbf_subject_deks["subj-alpha"].destroy_scheduled_duration == "86400s"
    )
    error_message = "Per-subject RTBF KMS DEKs must provision one key per subject with 24h crypto-shredding destroy window."
  }

  assert {
    condition = (
      length(google_bigquery_reservation.scheduled_queries) == 1
      && google_bigquery_reservation.scheduled_queries[0].slot_capacity == 0
      && google_bigquery_reservation.scheduled_queries[0].ignore_idle_slots == true
      && google_bigquery_reservation.scheduled_queries[0].autoscale[0].max_slots == 100
      && length(google_bigquery_reservation_assignment.scheduled_queries) == 1
      && google_bigquery_reservation_assignment.scheduled_queries[0].assignee == "projects/demo-bq-eval-sched-runner"
      && output.scheduled_query_reservation_name == "bq-eval-scheduled-queries"
    )
    error_message = "Opt-in scheduled query slot reservation must default to 0 baseline slots under STANDARD edition, isolate slots, and target assignee project."
  }
}

run "reject_standard_edition_with_baseline_slots" {
  command = plan

  variables {
    project_id                              = "demo-bq-eval-badstd"
    enable_scheduled_query_slot_reservation = true
    scheduled_query_reservation_edition     = "STANDARD"
    scheduled_query_reservation_slots       = 50
  }

  expect_failures = [google_bigquery_reservation.scheduled_queries]
}

run "reject_invalid_scheduled_query_autoscale_slots" {
  command = plan

  variables {
    project_id                                    = "demo-bq-eval-badslot"
    enable_scheduled_query_slot_reservation       = true
    scheduled_query_reservation_autoscale_max_slots = 75
  }

  expect_failures = [var.scheduled_query_reservation_autoscale_max_slots]
}

run "focus_billing_sync_guards_usd_and_converts_explicit_fx" {
  command = plan

  variables {
    project_id                   = "demo-bq-eval-fx"
    focus_billing_project_id     = "demo-billing-01"
    focus_billing_dataset_id     = "billing_export"
    focus_billing_table_id       = "focus_v1"
    focus_billing_currency       = "EUR"
    focus_billing_fx_rate_to_usd = 1.1
  }

  assert {
    condition = (
      length(google_bigquery_data_transfer_config.focus_billing_sync) == 1
      && strcontains(google_bigquery_data_transfer_config.focus_billing_sync[0].params["query"], "src.BillingCurrency")
      && strcontains(google_bigquery_data_transfer_config.focus_billing_sync[0].params["query"], "BillingCurrency=EUR")
      && strcontains(google_bigquery_data_transfer_config.focus_billing_sync[0].params["query"], "CAST(src.EffectiveCost AS FLOAT64) * 1.1")
    )
    error_message = "FOCUS sync query must reject unexpected BillingCurrency values and apply the explicit FX multiplier."
  }
}

run "reject_focus_billing_non_usd_without_fx_rate" {
  command = plan

  variables {
    project_id               = "demo-bq-eval-badfx"
    focus_billing_project_id = "demo-billing-01"
    focus_billing_dataset_id = "billing_export"
    focus_billing_table_id   = "focus_v1"
    focus_billing_currency   = "EUR"
  }

  expect_failures = [google_bigquery_data_transfer_config.focus_billing_sync]
}
