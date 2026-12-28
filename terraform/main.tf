# Standalone & Co-Located Single-Project Terraform Module for BQ Eval & FinOps.
# Defaults install standalone on a cold GCP project (create_* = true); setting
# create_shared_bucket = false, create_eval_dataset = false, and
# create_vertex_connection = false adopts existing co-located showcase resources.

provider "google" {
  project = var.project_id
  region  = var.region
}

provider "google-beta" {
  project = var.project_id
  region  = var.region
}

locals {
  base_apis = [
    "bigquery.googleapis.com",
    "bigqueryconnection.googleapis.com",
    "bigquerydatatransfer.googleapis.com",
    "aiplatform.googleapis.com",
    "storage.googleapis.com",
    "logging.googleapis.com",
    "observability.googleapis.com",
    "telemetry.googleapis.com",
  ]
  effective_lock_worm_retention       = var.lock_worm_retention || var.deployment_profile == "regulated_prod"
  effective_create_rtbf_kms           = var.create_rtbf_kms_keyring || var.deployment_profile == "regulated_prod"
  effective_enable_data_access_audits = var.enable_data_access_audit_logs || var.deployment_profile == "regulated_prod"
  effective_storage_kms_key_name = (
    var.storage_kms_key_name != "" ? var.storage_kms_key_name : var.kms_key_name
  )
  effective_log_bucket_location = (
    var.log_bucket_location != "" ? var.log_bucket_location : var.region
  )
  effective_log_bucket_id = (
    var.log_bucket_id != ""
    ? var.log_bucket_id
    : (local.effective_log_bucket_location == "global" ? "_Default" : "bq_eval_logs")
  )

  required_apis = toset(compact(concat(
    local.base_apis,
    local.effective_create_rtbf_kms ? ["cloudkms.googleapis.com"] : [],
    var.create_service_accounts ? ["iam.googleapis.com"] : [],
    var.enable_vpc_sc_perimeter ? ["accesscontextmanager.googleapis.com"] : [],
    var.enable_scheduled_query_slot_reservation ? ["bigqueryreservation.googleapis.com"] : [],
  )))

  resolved_bucket_name = var.shared_bucket_name != "" ? var.shared_bucket_name : var.project_id
  resolved_worm_bucket_name = (
    var.worm_archive_bucket_name != ""
    ? var.worm_archive_bucket_name
    : "${local.resolved_bucket_name}-worm"
  )

  trimmed_prefix    = trim(var.payload_prefix, "/")
  normalized_prefix = "${local.trimmed_prefix}/"
  trimmed_shape3    = trim(var.silver_shape3_prefix, "/")
  normalized_shape3 = "${local.trimmed_shape3}/"
  shape3_in_payload = startswith(local.normalized_shape3, local.normalized_prefix)
  biglake_viewer_expr = (
    var.create_silver_datasets && !local.shape3_in_payload
    ? "resource.name.startsWith(\"projects/_/buckets/${local.effective_bucket_name}/objects/${local.normalized_prefix}\") || resource.name.startsWith(\"projects/_/buckets/${local.effective_bucket_name}/objects/${local.normalized_shape3}\")"
    : "resource.name.startsWith(\"projects/_/buckets/${local.effective_bucket_name}/objects/${local.normalized_prefix}\")"
  )

  effective_bucket_name = (
    var.create_shared_bucket
    ? google_storage_bucket.shared[0].name
    : data.google_storage_bucket.shared[0].name
  )

  effective_eval_dataset_id = (
    var.create_eval_dataset
    ? google_bigquery_dataset.agent_eval[0].dataset_id
    : data.google_bigquery_dataset.agent_eval[0].dataset_id
  )

  effective_eval_internal_dataset_id = (
    var.create_eval_dataset
    ? google_bigquery_dataset.agent_eval_internal[0].dataset_id
    : data.google_bigquery_dataset.agent_eval_internal[0].dataset_id
  )

  effective_eval_handoff_dataset_id = (
    var.create_eval_dataset
    ? google_bigquery_dataset.agent_eval_handoff[0].dataset_id
    : data.google_bigquery_dataset.agent_eval_handoff[0].dataset_id
  )

  effective_source_region = var.source_region != "" ? var.source_region : var.region

  restricted_handoff_tables = [
    "gold_handoff_trace_eval",
    "gold_handoff_outcomes",
    "gold_handoff_outcome_traces",
    "gold_handoff_tombstones",
    "gold_handoff_staging_runs",
  ]

  transferred_handoff_tables = [
    "gold_handoff_trace_eval",
    "gold_handoff_outcomes",
    "gold_handoff_outcome_traces",
    "gold_handoff_eval_verdicts",
    "gold_handoff_sme_labels",
    "gold_handoff_bq_query_jobs",
    "gold_handoff_tombstones",
    "gold_handoff_staging_runs",
    "gold_handoff_open_waterfall",
    "gold_handoff_open_kpi",
    "gold_handoff_request_reconciliation",
    "gold_handoff_nudge_events",
    "gold_handoff_burst_metrics_1m",
    "gold_handoff_app_registry",
    "gold_handoff_capacity_pools",
    "gold_handoff_capacity_allocations",
    "gold_handoff_allowed_models",
    "gold_handoff_workload_thresholds",
  ]

  open_handoff_tables = [
    for tbl in local.transferred_handoff_tables : tbl
    if !contains(local.restricted_handoff_tables, tbl)
  ]

  handoff_cols = {
    for tbl in concat(local.transferred_handoff_tables, ["gold_handoff_batches"]) :
    tbl => [for col in jsondecode(file("${path.module}/../sql/gold/schema/${tbl}.json")) : col.name]
  }

  effective_connection_name = (
    var.create_vertex_connection
    ? google_bigquery_connection.vertex_ai[0].name
    : "projects/${var.project_id}/locations/${var.vertex_connection_location}/connections/${var.vertex_connection_id}"
  )

  effective_connection_sa = (
    var.create_vertex_connection
    ? google_bigquery_connection.vertex_ai[0].cloud_resource[0].service_account_id
    : var.vertex_connection_service_account_email
  )

  shape3_hive_prefix = "gs://${local.effective_bucket_name}/${local.normalized_shape3}"
  shape3_source_uri  = var.silver_shape3_format == "ICEBERG" ? "${local.shape3_hive_prefix}metadata/v1.metadata.json" : "${local.shape3_hive_prefix}*"
  effective_shape3_cache_mode = (
    var.silver_shape3_metadata_cache_mode != ""
    ? var.silver_shape3_metadata_cache_mode
    : (var.silver_shape3_format == "PARQUET" ? "MANUAL" : null)
  )

  silver_datasets = {
    internal   = { id = var.silver_internal_dataset_id, desc = "Silver internal spans, JCS UDF, unit_entitlements, and workflow_events copies." }
    ref        = { id = var.silver_ref_dataset_id, desc = "Silver SCD-2 reference tables (app_registry, tools, skill_registry, capacity pools, allowed_models)." }
    open       = { id = var.silver_open_dataset_id, desc = "Silver open text-free published TVFs, requests, burst_metrics_1m, and wrapper views." }
    restricted = { id = var.silver_restricted_dataset_id, desc = "Silver restricted caller-filtered TVFs and Shape-3 BigLake payloads." }
  }

  effective_workflow_events_sor_dataset_id = (
    var.workflow_events_sor_dataset_id != "" ? var.workflow_events_sor_dataset_id : var.silver_internal_dataset_id
  )
  effective_workflow_events_platform_dataset_id = (
    var.workflow_events_platform_dataset_id != "" ? var.workflow_events_platform_dataset_id : var.silver_internal_dataset_id
  )
  effective_workflow_events_app_dataset_id = (
    var.workflow_events_app_dataset_id != "" ? var.workflow_events_app_dataset_id : var.silver_internal_dataset_id
  )

  # Provision separate event landing datasets only when configured outside the four core Silver datasets;
  # operator grants writer IAM per dataset outside base Terraform.
  workflow_events_landing_datasets = {
    for ds_id in distinct([
      local.effective_workflow_events_sor_dataset_id,
      local.effective_workflow_events_platform_dataset_id,
      local.effective_workflow_events_app_dataset_id,
    ]) :
    ds_id => {
      id = ds_id
      desc = join("; ", compact([
        ds_id == local.effective_workflow_events_sor_dataset_id ? "workflow_events_sor (writers: trusted system-of-record pipelines only)" : "",
        ds_id == local.effective_workflow_events_platform_dataset_id ? "workflow_events_platform (writers: platform/gateway controls only)" : "",
        ds_id == local.effective_workflow_events_app_dataset_id ? "workflow_events_app (writers: application runtimes)" : "",
      ]))
    }
    if !contains([
      var.silver_internal_dataset_id,
      var.silver_ref_dataset_id,
      var.silver_open_dataset_id,
      var.silver_restricted_dataset_id,
    ], ds_id)
  }

  effective_labels = merge(var.labels, {
    power_policy       = var.power_policy
    deployment_profile = var.deployment_profile
  })

  scheduled_judge_disabled            = var.power_policy != "active" || !var.enable_scheduled_judge
  scheduled_staging_disabled          = var.power_policy != "active" || !var.enable_scheduled_gold_staging
  scheduled_handoff_transfer_disabled = var.power_policy != "active" || !var.enable_scheduled_gold_staging || var.hub_project_id == ""
  scheduled_worm_archive_disabled     = var.power_policy != "active" || !var.enable_scheduled_worm_archive
  trimmed_worm_prefix                 = trim(var.worm_archive_prefix, "/")
  enable_focus_billing_sync           = var.focus_billing_project_id != "" && var.focus_billing_dataset_id != "" && var.focus_billing_table_id != ""
  focus_target_project_id             = var.hub_project_id != "" ? var.hub_project_id : var.project_id

  effective_lister_role = (
    var.create_shared_bucket_lister_role
    ? google_project_iam_custom_role.biglake_lister[0].name
    : var.shared_bucket_lister_role_name
  )

  # Dedicated operational service accounts are created by default unless explicit emails are supplied.
  create_open_staging_sa       = var.create_service_accounts && var.open_staging_service_account_email == ""
  create_restricted_staging_sa = var.create_service_accounts && var.restricted_staging_service_account_email == ""
  create_judge_sa              = var.create_service_accounts && var.judge_transfer_service_account_email == ""
  create_handoff_transfer_sa   = var.create_service_accounts && var.hub_project_id != "" && var.handoff_transfer_service_account_email == ""

  has_open_staging_sa       = local.create_open_staging_sa || var.open_staging_service_account_email != ""
  has_restricted_staging_sa = local.create_restricted_staging_sa || var.restricted_staging_service_account_email != ""
  has_judge_sa              = local.create_judge_sa || var.judge_transfer_service_account_email != ""
  has_handoff_transfer_sa   = local.create_handoff_transfer_sa || var.handoff_transfer_service_account_email != ""

  effective_open_staging_sa_email = (
    var.open_staging_service_account_email != ""
    ? var.open_staging_service_account_email
    : (local.create_open_staging_sa ? google_service_account.open_staging[0].email : null)
  )
  effective_restricted_staging_sa_email = (
    var.restricted_staging_service_account_email != ""
    ? var.restricted_staging_service_account_email
    : (local.create_restricted_staging_sa ? google_service_account.restricted_staging[0].email : null)
  )
  effective_judge_sa_email = (
    var.judge_transfer_service_account_email != ""
    ? var.judge_transfer_service_account_email
    : (local.create_judge_sa ? google_service_account.judge[0].email : null)
  )
  effective_handoff_transfer_sa_email = (
    var.handoff_transfer_service_account_email != ""
    ? var.handoff_transfer_service_account_email
    : (local.create_handoff_transfer_sa ? google_service_account.handoff_transfer[0].email : null)
  )
}

resource "google_project_service" "apis" {
  for_each = var.manage_apis ? local.required_apis : toset([])

  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

resource "google_storage_bucket" "shared" {
  count = var.create_shared_bucket ? 1 : 0

  project                     = var.project_id
  name                        = local.resolved_bucket_name
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = !var.deletion_protection
  labels                      = local.effective_labels

  versioning {
    enabled = true
  }

  dynamic "encryption" {
    for_each = local.effective_storage_kms_key_name != "" ? [1] : []
    content {
      default_kms_key_name = local.effective_storage_kms_key_name
    }
  }

  dynamic "lifecycle_rule" {
    for_each = var.enable_payload_lifecycle_delete ? [1] : []
    content {
      action {
        type = "Delete"
      }
      condition {
        age            = var.payload_retention_days
        matches_prefix = [local.normalized_prefix]
      }
    }
  }

  lifecycle {
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || local.effective_storage_kms_key_name != ""
      error_message = "deployment_profile = \"regulated_prod\" requires kms_key_name or storage_kms_key_name for CMEK encryption on the shared GCS bucket."
    }
  }
}

data "google_storage_bucket" "shared" {
  count = var.create_shared_bucket ? 0 : 1

  name = local.resolved_bucket_name
}

resource "google_storage_bucket" "gold_worm_archive" {
  count = var.create_worm_archive_bucket ? 1 : 0

  project                     = var.project_id
  name                        = local.resolved_worm_bucket_name
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = !var.deletion_protection
  labels                      = local.effective_labels

  retention_policy {
    retention_period = var.worm_retention_seconds
    is_locked        = local.effective_lock_worm_retention
  }

  dynamic "encryption" {
    for_each = local.effective_storage_kms_key_name != "" ? [1] : []
    content {
      default_kms_key_name = local.effective_storage_kms_key_name
    }
  }

  lifecycle {
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || local.effective_storage_kms_key_name != ""
      error_message = "deployment_profile = \"regulated_prod\" requires kms_key_name or storage_kms_key_name for CMEK encryption on the Gold WORM bucket."
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_kms_key_ring" "rtbf_subject_keys" {
  count = local.effective_create_rtbf_kms ? 1 : 0

  project  = var.project_id
  name     = "bq-eval-rtbf-subjects"
  location = var.region

  depends_on = [google_project_service.apis]
}

resource "google_kms_crypto_key" "rtbf_subject_dek_template" {
  count = local.effective_create_rtbf_kms ? 1 : 0

  name                       = "subject-dek-template"
  key_ring                   = google_kms_key_ring.rtbf_subject_keys[0].id
  purpose                    = "ENCRYPT_DECRYPT"
  rotation_period            = var.rtbf_dek_rotation_period
  destroy_scheduled_duration = var.rtbf_dek_destroy_scheduled_duration
  labels                     = local.effective_labels
}

resource "google_kms_crypto_key" "rtbf_subject_deks" {
  for_each = local.effective_create_rtbf_kms ? toset(var.rtbf_subject_ids) : toset([])

  name                       = "subject-dek-${each.key}"
  key_ring                   = google_kms_key_ring.rtbf_subject_keys[0].id
  purpose                    = "ENCRYPT_DECRYPT"
  rotation_period            = var.rtbf_dek_rotation_period
  destroy_scheduled_duration = var.rtbf_dek_destroy_scheduled_duration
  labels = merge(local.effective_labels, {
    rtbf_subject = lower(replace(each.key, "/[^a-zA-Z0-9_-]/", "_"))
  })
}

resource "google_bigquery_dataset" "agent_eval" {
  count = var.create_eval_dataset ? 1 : 0

  project                    = var.project_id
  dataset_id                 = var.eval_dataset_id
  friendly_name              = "BQ Eval & FinOps (Gold)"
  description                = "BigQuery Gold Evaluation, MRM Calibration, WORM Audit, and CPVO FinOps over Silver."
  location                   = var.dataset_location
  delete_contents_on_destroy = !var.deletion_protection
  labels                     = local.effective_labels

  dynamic "default_encryption_configuration" {
    for_each = var.kms_key_name != "" ? [1] : []
    content {
      kms_key_name = var.kms_key_name
    }
  }

  lifecycle {
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || var.kms_key_name != ""
      error_message = "deployment_profile = \"regulated_prod\" requires kms_key_name for CMEK encryption on agent_eval."
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_dataset" "agent_eval_internal" {
  count = var.create_eval_dataset ? 1 : 0

  project                    = var.project_id
  dataset_id                 = var.eval_internal_dataset_id
  friendly_name              = "BQ Eval Internal Staging (Gold)"
  description                = "Hidden trace/outcome-grain Gold staging tables accessed exclusively via 2-hop Authorized Views in agent_eval."
  location                   = var.dataset_location
  delete_contents_on_destroy = !var.deletion_protection
  labels                     = local.effective_labels

  dynamic "default_encryption_configuration" {
    for_each = var.kms_key_name != "" ? [1] : []
    content {
      kms_key_name = var.kms_key_name
    }
  }

  lifecycle {
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || var.kms_key_name != ""
      error_message = "deployment_profile = \"regulated_prod\" requires kms_key_name for CMEK encryption on agent_eval_internal."
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_dataset" "agent_eval_handoff" {
  count = var.create_eval_dataset ? 1 : 0

  project                    = var.project_id
  dataset_id                 = var.eval_handoff_dataset_id
  friendly_name              = "BQ Eval Region-to-Hub Hand-Off (Gold)"
  description                = "Dedicated text-free, tenant-free region-to-hub Gold hand-off dataset keyed by source_region and window (ADR-055)."
  location                   = var.dataset_location
  delete_contents_on_destroy = !var.deletion_protection
  labels                     = local.effective_labels

  dynamic "default_encryption_configuration" {
    for_each = var.kms_key_name != "" ? [1] : []
    content {
      kms_key_name = var.kms_key_name
    }
  }

  lifecycle {
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || var.kms_key_name != ""
      error_message = "deployment_profile = \"regulated_prod\" requires kms_key_name for CMEK encryption on agent_eval_handoff."
    }
  }

  depends_on = [google_project_service.apis]
}

data "google_bigquery_dataset" "agent_eval" {
  count = var.create_eval_dataset ? 0 : 1

  project    = var.project_id
  dataset_id = var.eval_dataset_id
}

data "google_bigquery_dataset" "agent_eval_internal" {
  count = var.create_eval_dataset ? 0 : 1

  project    = var.project_id
  dataset_id = var.eval_internal_dataset_id
}

data "google_bigquery_dataset" "agent_eval_handoff" {
  count = var.create_eval_dataset ? 0 : 1

  project    = var.project_id
  dataset_id = var.eval_handoff_dataset_id
}

resource "google_bigquery_connection" "vertex_ai" {
  count = var.create_vertex_connection ? 1 : 0

  project       = var.project_id
  location      = var.vertex_connection_location
  connection_id = var.vertex_connection_id
  friendly_name = "BQ Eval Vertex AI & BigLake Connection"
  description   = "Cloud Resource connection for Shape-3 BigLake payload tables and AI.GENERATE_TABLE judges."

  cloud_resource {}

  depends_on = [google_project_service.apis]
}

resource "google_project_iam_member" "vertex_ai_user" {
  count = var.create_vertex_connection ? 1 : 0

  project = var.project_id
  role    = "roles/aiplatform.user"
  member  = "serviceAccount:${google_bigquery_connection.vertex_ai[0].cloud_resource[0].service_account_id}"
}

resource "google_project_iam_custom_role" "biglake_lister" {
  count = var.create_shared_bucket_lister_role && (var.create_vertex_connection || var.vertex_connection_service_account_email != "") ? 1 : 0

  project     = var.project_id
  role_id     = "bq_eval_shared_bucket_lister"
  title       = "BQ Eval Shared Bucket Lister"
  description = "Minimal storage.objects.list role for BigLake single-bucket prefix queries."
  permissions = ["storage.objects.list"]
}

resource "google_storage_bucket_iam_member" "biglake_lister" {
  count = (var.create_vertex_connection || var.vertex_connection_service_account_email != "") && (var.create_shared_bucket_lister_role || var.shared_bucket_lister_role_name != "") ? 1 : 0

  bucket = local.effective_bucket_name
  role   = local.effective_lister_role
  member = "serviceAccount:${local.effective_connection_sa}"
}

resource "google_storage_bucket_iam_member" "biglake_viewer" {
  count = var.create_vertex_connection || var.vertex_connection_service_account_email != "" ? 1 : 0

  bucket = local.effective_bucket_name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${local.effective_connection_sa}"

  dynamic "condition" {
    for_each = local.normalized_prefix != "" ? [1] : []
    content {
      title       = "bq_eval_prefix_biglake_viewer"
      description = "Scope BigLake Object Table viewer reads strictly to the configured payload prefix."
      expression  = local.biglake_viewer_expr
    }
  }
}

resource "google_bigquery_dataset" "silver" {
  for_each = var.create_silver_datasets ? local.silver_datasets : {}

  project                    = var.project_id
  dataset_id                 = each.value.id
  friendly_name              = "BQ Eval Silver (${each.key})"
  description                = each.value.desc
  location                   = var.dataset_location
  delete_contents_on_destroy = !var.deletion_protection
  labels                     = local.effective_labels

  dynamic "default_encryption_configuration" {
    for_each = var.kms_key_name != "" ? [1] : []
    content {
      kms_key_name = var.kms_key_name
    }
  }

  lifecycle {
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || var.kms_key_name != ""
      error_message = "deployment_profile = \"regulated_prod\" requires kms_key_name for CMEK encryption on Silver datasets."
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_dataset" "workflow_events_landing" {
  for_each = var.create_silver_datasets ? local.workflow_events_landing_datasets : {}

  project                    = var.project_id
  dataset_id                 = each.value.id
  friendly_name              = "BQ Eval Event Landing (${each.key})"
  description                = "Isolated workflow_events landing dataset: ${each.value.desc}."
  location                   = var.dataset_location
  delete_contents_on_destroy = !var.deletion_protection
  labels                     = local.effective_labels

  dynamic "default_encryption_configuration" {
    for_each = var.kms_key_name != "" ? [1] : []
    content {
      kms_key_name = var.kms_key_name
    }
  }

  lifecycle {
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || var.kms_key_name != ""
      error_message = "deployment_profile = \"regulated_prod\" requires kms_key_name for CMEK encryption on workflow_events landing datasets."
    }
  }

  depends_on = [google_project_service.apis]
}

resource "time_sleep" "biglake_iam_propagation" {
  count = var.create_silver_datasets && (var.create_vertex_connection || var.vertex_connection_service_account_email != "") ? 1 : 0

  create_duration = var.iam_propagation_wait_duration

  triggers = {
    bucket_name   = local.effective_bucket_name
    connection_sa = local.effective_connection_sa
    viewer_expr   = local.biglake_viewer_expr
  }

  depends_on = [
    google_project_iam_member.vertex_ai_user,
    google_storage_bucket_iam_member.biglake_viewer,
    google_storage_bucket_iam_member.biglake_lister,
  ]
}

resource "google_bigquery_table" "shape3_payloads" {
  count = var.create_silver_datasets ? 1 : 0

  project             = var.project_id
  dataset_id          = google_bigquery_dataset.silver["restricted"].dataset_id
  table_id            = "shape3_payloads"
  description         = "Hive-partitioned BigLake external table over Shape-3 content-by-reference payloads."
  deletion_protection = var.deletion_protection
  labels              = local.effective_labels

  schema = var.silver_shape3_format == "ICEBERG" ? null : jsonencode([
    { name = "ref_uri", type = "STRING", mode = "NULLABLE", description = "Canonical storage URI referenced by gen_ai.*.messages_ref." },
    { name = "payload", type = "JSON", mode = "NULLABLE", description = "Stored OTel GenAI message array payload." }
  ])
  max_staleness = local.effective_shape3_cache_mode != null ? var.silver_shape3_max_staleness : null

  external_data_configuration {
    autodetect            = false
    ignore_unknown_values = var.silver_shape3_format == "ICEBERG" ? false : true
    source_format         = var.silver_shape3_format
    source_uris           = [local.shape3_source_uri]
    connection_id         = local.effective_connection_name
    metadata_cache_mode   = local.effective_shape3_cache_mode

    dynamic "hive_partitioning_options" {
      for_each = var.silver_shape3_format == "ICEBERG" ? [] : [1]
      content {
        mode                     = "CUSTOM"
        source_uri_prefix        = "${local.shape3_hive_prefix}{dt:DATE}/{hr:STRING}"
        require_partition_filter = true
      }
    }
  }

  # BigQuery appends Hive partition columns (dt, hr) to table.schema and normalizes connection_id
  # to dotted project.location.id form on readback; ignore those API-managed drifts to avoid
  # forcing table replacement on subsequent applies (especially with deletion_protection = true).
  lifecycle {
    ignore_changes = [
      schema,
      external_data_configuration[0].connection_id,
    ]
  }

  depends_on = [
    google_storage_bucket_iam_member.biglake_viewer,
    google_storage_bucket_iam_member.biglake_lister,
    time_sleep.biglake_iam_propagation,
  ]
}

resource "google_logging_project_bucket_config" "default_analytics" {
  count = var.create_logging_link ? 1 : 0

  project          = var.project_id
  location         = local.effective_log_bucket_location
  bucket_id        = local.effective_log_bucket_id
  enable_analytics = true
  retention_days   = var.manage_default_log_retention ? var.default_log_retention_days : null

  lifecycle {
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || local.effective_log_bucket_location != "global"
      error_message = "deployment_profile = \"regulated_prod\" forbids a global Cloud Logging bucket; configure a regional log_bucket_location."
    }
    precondition {
      condition     = local.effective_log_bucket_location == "global" || can(regex("^[a-zA-Z0-9]", local.effective_log_bucket_id))
      error_message = "Regional Cloud Logging buckets cannot use reserved IDs starting with '_' (_Default exists only in global); set an alphanumeric log_bucket_id or leave empty for default \"bq_eval_logs\"."
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_logging_linked_dataset" "obs_logs" {
  count = var.create_logging_link ? 1 : 0

  parent      = "projects/${var.project_id}"
  location    = local.effective_log_bucket_location
  bucket      = google_logging_project_bucket_config.default_analytics[0].bucket_id
  link_id     = "obs_logs"
  description = "Cloud Logging analytics linked dataset (_AllLogs) for gateway requests and events."
}

resource "google_bigquery_data_transfer_config" "daily_quota_guarded_judge" {
  count = var.enable_scheduled_judge ? 1 : 0

  project                = var.project_id
  display_name           = "bq-eval-daily-quota-guarded-judge"
  location               = var.dataset_location
  data_source_id         = "scheduled_query"
  schedule               = var.judge_schedule
  disabled               = local.scheduled_judge_disabled
  destination_dataset_id = local.effective_eval_dataset_id
  service_account_name   = local.effective_judge_sa_email

  params = {
    query = "CALL `${var.project_id}.${local.effective_eval_dataset_id}.run_daily_quota_guarded_judge`('${var.judge_rubric_id}', ${var.judge_canary_sample_pct}, ${var.judge_max_output_tokens}, '${var.judge_thinking_level}', 24, '');"
  }

  lifecycle {
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || local.has_judge_sa
      error_message = "deployment_profile = \"regulated_prod\" requires a dedicated judge service account (create_service_accounts = true or explicit judge_transfer_service_account_email)."
    }
  }
}

resource "google_bigquery_data_transfer_config" "refresh_gold_open_staging" {
  count = var.enable_scheduled_gold_staging ? 1 : 0

  project                = var.project_id
  display_name           = "bq-eval-refresh-gold-open-staging"
  location               = var.dataset_location
  data_source_id         = "scheduled_query"
  schedule               = var.gold_staging_schedule
  disabled               = local.scheduled_staging_disabled
  destination_dataset_id = local.effective_eval_dataset_id
  service_account_name   = local.effective_open_staging_sa_email

  params = {
    query = "CALL `${var.project_id}.${local.effective_eval_dataset_id}.refresh_gold_open_staging`(TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 HOUR), CURRENT_TIMESTAMP());"
  }

  lifecycle {
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || local.has_open_staging_sa
      error_message = "deployment_profile = \"regulated_prod\" requires a dedicated Open staging service account (create_service_accounts = true or explicit open_staging_service_account_email)."
    }
  }
}

resource "google_bigquery_data_transfer_config" "refresh_gold_restricted_staging" {
  count = var.enable_scheduled_gold_staging ? 1 : 0

  project                = var.project_id
  display_name           = "bq-eval-refresh-gold-restricted-staging"
  location               = var.dataset_location
  data_source_id         = "scheduled_query"
  schedule               = var.gold_staging_schedule
  disabled               = local.scheduled_staging_disabled
  destination_dataset_id = local.effective_eval_internal_dataset_id
  service_account_name   = local.effective_restricted_staging_sa_email

  params = {
    query = <<-EOT
      DECLARE v_to TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
      DECLARE v_from TIMESTAMP DEFAULT COALESCE(
        (
          SELECT MAX(window_to_time)
          FROM `${var.project_id}.${local.effective_eval_handoff_dataset_id}.gold_handoff_staging_runs`
          WHERE source_region = '${local.effective_source_region}' AND run_status = 'SUCCEEDED'
        ),
        TIMESTAMP_SUB(v_to, INTERVAL 2 HOUR)
      );
      SET v_from = LEAST(v_from, TIMESTAMP_SUB(v_to, INTERVAL 2 HOUR));
      CALL `${var.project_id}.${local.effective_eval_internal_dataset_id}.refresh_gold_restricted_staging`(v_from, v_to);
    EOT
  }

  lifecycle {
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || local.has_restricted_staging_sa
      error_message = "deployment_profile = \"regulated_prod\" requires a dedicated Restricted staging service account (create_service_accounts = true or explicit restricted_staging_service_account_email)."
    }
  }
}

resource "google_bigquery_data_transfer_config" "hub_handoff_transfer" {
  count = var.hub_project_id != "" && var.enable_scheduled_gold_staging ? 1 : 0

  project                = var.hub_project_id
  display_name           = "bq-eval-hub-handoff-transfer-${local.effective_source_region}"
  location               = var.dataset_location
  data_source_id         = "scheduled_query"
  schedule               = var.handoff_transfer_schedule
  disabled               = local.scheduled_handoff_transfer_disabled
  destination_dataset_id = var.hub_handoff_dataset_id
  service_account_name   = local.effective_handoff_transfer_sa_email

  lifecycle {
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || local.has_handoff_transfer_sa
      error_message = "deployment_profile = \"regulated_prod\" requires a dedicated Hub hand-off transfer service account (create_service_accounts = true or explicit handoff_transfer_service_account_email)."
    }
  }

  params = {
    # The rendered query names one regional dataset, the hand-off dataset: the account above needs
    # BigQuery read on that dataset and on no other dataset of the regional project.
    query = templatefile("${path.module}/../sql/gold/templates/gold_hub_transfer.sql.tpl", {
      source_project                  = var.project_id
      source_handoff_dataset          = local.effective_eval_handoff_dataset_id
      hub_project                     = var.hub_project_id
      hub_handoff_dataset             = var.hub_handoff_dataset_id
      source_region                   = local.effective_source_region
      transport_mode                  = "bq_same_location"
      from_expr                       = "TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 HOUR)"
      to_expr                         = "CURRENT_TIMESTAMP()"
      batch_expr                      = "CONCAT('xfer-${local.effective_source_region}-', FORMAT_TIMESTAMP('%Y%m%dT%H%M%SZ', v_from), '-', FORMAT_TIMESTAMP('%Y%m%dT%H%M%SZ', v_to))"
      active_window_hours             = tostring(var.handoff_active_window_hours)
      open_writer_watermark_sql       = join("\n            UNION ALL ", [for tbl in local.open_handoff_tables : "SELECT MAX(staged_at) AS ts FROM _xfer_${tbl}"])
      restricted_writer_watermark_sql = join("\n            UNION ALL ", [for tbl in local.restricted_handoff_tables : "SELECT MAX(staged_at) AS ts FROM _xfer_${tbl}"])
      cols_trace_eval                 = join(", ", local.handoff_cols["gold_handoff_trace_eval"])
      cols_outcomes                   = join(", ", local.handoff_cols["gold_handoff_outcomes"])
      cols_outcome_traces             = join(", ", local.handoff_cols["gold_handoff_outcome_traces"])
      cols_eval_verdicts              = join(", ", local.handoff_cols["gold_handoff_eval_verdicts"])
      cols_sme_labels                 = join(", ", local.handoff_cols["gold_handoff_sme_labels"])
      cols_bq_query_jobs              = join(", ", local.handoff_cols["gold_handoff_bq_query_jobs"])
      cols_tombstones                 = join(", ", local.handoff_cols["gold_handoff_tombstones"])
      cols_staging_runs               = join(", ", local.handoff_cols["gold_handoff_staging_runs"])
      cols_open_waterfall             = join(", ", local.handoff_cols["gold_handoff_open_waterfall"])
      cols_open_kpi                   = join(", ", local.handoff_cols["gold_handoff_open_kpi"])
      cols_request_reconciliation     = join(", ", local.handoff_cols["gold_handoff_request_reconciliation"])
      cols_nudge_events               = join(", ", local.handoff_cols["gold_handoff_nudge_events"])
      cols_burst_metrics_1m           = join(", ", local.handoff_cols["gold_handoff_burst_metrics_1m"])
      cols_app_registry               = join(", ", local.handoff_cols["gold_handoff_app_registry"])
      cols_capacity_pools             = join(", ", local.handoff_cols["gold_handoff_capacity_pools"])
      cols_capacity_allocations       = join(", ", local.handoff_cols["gold_handoff_capacity_allocations"])
      cols_allowed_models             = join(", ", local.handoff_cols["gold_handoff_allowed_models"])
      cols_workload_thresholds        = join(", ", local.handoff_cols["gold_handoff_workload_thresholds"])
      cols_batches                    = join(", ", local.handoff_cols["gold_handoff_batches"])
    })
  }
}

resource "google_bigquery_data_transfer_config" "focus_billing_sync" {
  count = local.enable_focus_billing_sync && var.enable_scheduled_gold_staging ? 1 : 0

  project                = local.focus_target_project_id
  display_name           = "bq-eval-focus-billing-sync"
  location               = var.dataset_location
  data_source_id         = "scheduled_query"
  schedule               = var.focus_billing_sync_schedule
  disabled               = local.scheduled_staging_disabled
  destination_dataset_id = local.effective_eval_dataset_id
  service_account_name   = var.hub_project_id != "" ? local.effective_handoff_transfer_sa_email : local.effective_open_staging_sa_email

  lifecycle {
    precondition {
      condition     = var.focus_billing_currency == "USD" ? true : (var.focus_billing_fx_rate_to_usd == null ? false : var.focus_billing_fx_rate_to_usd > 0)
      error_message = "Non-USD focus_billing_currency requires a positive focus_billing_fx_rate_to_usd conversion rate."
    }
    precondition {
      condition     = var.focus_billing_currency != "USD" ? true : (var.focus_billing_fx_rate_to_usd == null ? true : var.focus_billing_fx_rate_to_usd == 1)
      error_message = "focus_billing_fx_rate_to_usd must be null or 1 when focus_billing_currency is USD."
    }
  }

  params = {
    query = <<-SQL
      MERGE INTO `${local.focus_target_project_id}.${local.effective_eval_dataset_id}.cloud_billing_focus_export` AS target
      USING (
        WITH normalized AS (
          SELECT
            src.BillingAccountId AS billing_account_id,
            src.SubAccountId AS sub_account_id,
            src.ChargePeriodStart AS charge_period_start,
            src.ChargePeriodEnd AS charge_period_end,
            src.BillingPeriodStart AS billing_period_start,
            COALESCE(NULLIF(TRIM(src.RegionId), ''), 'global') AS source_region,
            src.RegionId AS region_id,
            src.ServiceName AS service_name,
            src.SkuId AS sku_id,
            src.SkuDescription AS sku_description,
            src.ChargeCategory AS charge_category,
            src.PricingCategory AS pricing_category,
            src.CommitmentDiscountId AS commitment_discount_id,
            src.CommitmentDiscountStatus AS commitment_discount_status,
            (
              SELECT NULLIF(TRIM(t.value), '')
              FROM UNNEST(src.Tags) AS t
              WHERE t.key IN ('apphub_application_id', 'workload_id')
                AND NULLIF(TRIM(t.value), '') IS NOT NULL
              ORDER BY CASE WHEN t.key = 'apphub_application_id' THEN 0 WHEN t.key = 'workload_id' THEN 1 ELSE 999 END
              LIMIT 1
            ) AS workload_id,
            (
              SELECT NULLIF(TRIM(t.value), '')
              FROM UNNEST(src.Tags) AS t
              WHERE t.key IN ('cost_center')
                AND NULLIF(TRIM(t.value), '') IS NOT NULL
              LIMIT 1
            ) AS cost_center,
            IF(UPPER(TRIM(COALESCE(src.BillingCurrency, ''))) != '${var.focus_billing_currency}', CAST(ERROR(CONCAT('FOCUS sync expected BillingCurrency=${var.focus_billing_currency}, got ', COALESCE(src.BillingCurrency, '<NULL>'))) AS FLOAT64), CAST(src.ListCost AS FLOAT64) * ${coalesce(var.focus_billing_fx_rate_to_usd, 1)}) AS list_cost_usd,
            IF(UPPER(TRIM(COALESCE(src.BillingCurrency, ''))) != '${var.focus_billing_currency}', CAST(ERROR(CONCAT('FOCUS sync expected BillingCurrency=${var.focus_billing_currency}, got ', COALESCE(src.BillingCurrency, '<NULL>'))) AS FLOAT64), CAST(src.ContractedCost AS FLOAT64) * ${coalesce(var.focus_billing_fx_rate_to_usd, 1)}) AS contracted_cost_usd,
            IF(UPPER(TRIM(COALESCE(src.BillingCurrency, ''))) != '${var.focus_billing_currency}', CAST(ERROR(CONCAT('FOCUS sync expected BillingCurrency=${var.focus_billing_currency}, got ', COALESCE(src.BillingCurrency, '<NULL>'))) AS FLOAT64), CAST(src.EffectiveCost AS FLOAT64) * ${coalesce(var.focus_billing_fx_rate_to_usd, 1)}) AS effective_cost_usd,
            IF(UPPER(TRIM(COALESCE(src.BillingCurrency, ''))) != '${var.focus_billing_currency}', CAST(ERROR(CONCAT('FOCUS sync expected BillingCurrency=${var.focus_billing_currency}, got ', COALESCE(src.BillingCurrency, '<NULL>'))) AS FLOAT64), CAST(src.BilledCost AS FLOAT64) * ${coalesce(var.focus_billing_fx_rate_to_usd, 1)}) AS billed_cost_usd,
            CAST(src.ConsumedQuantity AS FLOAT64) AS consumed_quantity,
            src.ConsumedUnit AS consumed_unit,
            TO_JSON_STRING(src.Tags) AS tags_json
          FROM `${var.focus_billing_project_id}.${var.focus_billing_dataset_id}.${var.focus_billing_table_id}` AS src
          WHERE DATE(src.ChargePeriodStart) >= DATE_SUB(CURRENT_DATE(), INTERVAL ${var.focus_billing_lookback_days} DAY)
            AND src.ServiceName IN ('Vertex AI', 'Generative AI on Vertex AI')
        )
        SELECT
          TO_HEX(SHA256(CONCAT(
            COALESCE(billing_account_id, ''), '|',
            COALESCE(sub_account_id, ''), '|',
            COALESCE(FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', charge_period_start), ''), '|',
            COALESCE(FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', charge_period_end), ''), '|',
            COALESCE(FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', billing_period_start), ''), '|',
            COALESCE(source_region, 'global'), '|',
            COALESCE(region_id, ''), '|',
            COALESCE(service_name, ''), '|',
            COALESCE(sku_id, ''), '|',
            COALESCE(sku_description, ''), '|',
            COALESCE(charge_category, ''), '|',
            COALESCE(pricing_category, ''), '|',
            COALESCE(commitment_discount_id, ''), '|',
            COALESCE(commitment_discount_status, ''), '|',
            COALESCE(workload_id, ''), '|',
            COALESCE(cost_center, ''), '|',
            COALESCE(consumed_unit, ''), '|',
            COALESCE(tags_json, '')
          ))) AS billing_row_id,
          billing_account_id, sub_account_id, charge_period_start, charge_period_end,
          billing_period_start, source_region, region_id, service_name, sku_id,
          sku_description, charge_category, pricing_category, commitment_discount_id,
          commitment_discount_status, workload_id, cost_center,
          SUM(COALESCE(list_cost_usd, 0.0)) AS list_cost_usd,
          SUM(COALESCE(contracted_cost_usd, 0.0)) AS contracted_cost_usd,
          SUM(COALESCE(effective_cost_usd, 0.0)) AS effective_cost_usd,
          SUM(COALESCE(billed_cost_usd, 0.0)) AS billed_cost_usd,
          SUM(COALESCE(consumed_quantity, 0.0)) AS consumed_quantity,
          consumed_unit, tags_json, CURRENT_TIMESTAMP() AS ingested_at
        FROM normalized
        GROUP BY 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 23, 24
      ) AS incoming
      ON target.billing_row_id = incoming.billing_row_id
        AND DATE(target.charge_period_start) >= DATE_SUB(CURRENT_DATE(), INTERVAL ${var.focus_billing_lookback_days} DAY)
      WHEN MATCHED THEN UPDATE SET
        billing_account_id = incoming.billing_account_id, sub_account_id = incoming.sub_account_id,
        charge_period_end = incoming.charge_period_end, billing_period_start = incoming.billing_period_start,
        source_region = incoming.source_region, region_id = incoming.region_id,
        service_name = incoming.service_name, sku_id = incoming.sku_id,
        sku_description = incoming.sku_description, charge_category = incoming.charge_category,
        pricing_category = incoming.pricing_category, commitment_discount_id = incoming.commitment_discount_id,
        commitment_discount_status = incoming.commitment_discount_status,
        workload_id = incoming.workload_id, cost_center = incoming.cost_center,
        list_cost_usd = incoming.list_cost_usd, contracted_cost_usd = incoming.contracted_cost_usd,
        effective_cost_usd = incoming.effective_cost_usd, billed_cost_usd = incoming.billed_cost_usd,
        consumed_quantity = incoming.consumed_quantity, consumed_unit = incoming.consumed_unit,
        tags_json = incoming.tags_json, ingested_at = incoming.ingested_at
      WHEN NOT MATCHED THEN INSERT (
        billing_row_id, billing_account_id, sub_account_id, charge_period_start, charge_period_end,
        billing_period_start, source_region, region_id, service_name, sku_id, sku_description,
        charge_category, pricing_category, commitment_discount_id, commitment_discount_status,
        workload_id, cost_center, list_cost_usd, contracted_cost_usd, effective_cost_usd,
        billed_cost_usd, consumed_quantity, consumed_unit, tags_json, ingested_at
      ) VALUES (
        incoming.billing_row_id, incoming.billing_account_id, incoming.sub_account_id,
        incoming.charge_period_start, incoming.charge_period_end, incoming.billing_period_start,
        incoming.source_region, incoming.region_id, incoming.service_name, incoming.sku_id,
        incoming.sku_description, incoming.charge_category, incoming.pricing_category,
        incoming.commitment_discount_id, incoming.commitment_discount_status,
        incoming.workload_id, incoming.cost_center, incoming.list_cost_usd,
        incoming.contracted_cost_usd, incoming.effective_cost_usd, incoming.billed_cost_usd,
        incoming.consumed_quantity, incoming.consumed_unit, incoming.tags_json, incoming.ingested_at
      )
    SQL
  }
}

resource "google_bigquery_data_transfer_config" "worm_snapshot_archive" {
  count = var.enable_scheduled_worm_archive ? 1 : 0

  project              = var.project_id
  display_name         = "bq-eval-worm-snapshot-archive"
  location             = var.dataset_location
  data_source_id       = "scheduled_query"
  schedule             = var.worm_archive_schedule
  disabled             = local.scheduled_worm_archive_disabled
  service_account_name = local.effective_restricted_staging_sa_email

  params = {
    query = <<-SQL
      EXECUTE IMMEDIATE CONCAT(
        "EXPORT DATA OPTIONS(uri='gs://${local.resolved_worm_bucket_name}/${local.trimmed_worm_prefix}/dt=",
        FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE('UTC'), INTERVAL 1 DAY)),
        "/ts=",
        FORMAT_TIMESTAMP('%Y%m%dT%H%M%SZ', CURRENT_TIMESTAMP()),
        "/worm-*.json', format='JSON', overwrite=false) AS ",
        "SELECT * FROM `${var.project_id}.${local.effective_eval_dataset_id}.v_gold_worm_snapshot_candidates` ",
        "WHERE DATE(snapshot_time) = DATE_SUB(CURRENT_DATE('UTC'), INTERVAL 1 DAY)"
      );
    SQL
  }

  lifecycle {
    precondition {
      condition     = var.create_worm_archive_bucket || var.worm_archive_bucket_name != ""
      error_message = "enable_scheduled_worm_archive = true requires create_worm_archive_bucket = true or an explicit worm_archive_bucket_name."
    }
    precondition {
      condition     = var.deployment_profile != "regulated_prod" || local.has_restricted_staging_sa
      error_message = "deployment_profile = \"regulated_prod\" with enable_scheduled_worm_archive = true requires a dedicated restricted staging SA."
    }
  }

  depends_on = [google_storage_bucket.gold_worm_archive]
}

# BigQuery scheduled queries accept no max_bytes_billed option; opt-in isolated slot reservation
# enforces a hard compute ceiling. Point scheduled_query_reservation_assignee_project_id at a
# dedicated scheduled-query runner project when interactive BI queries run in var.project_id.
resource "google_bigquery_reservation" "scheduled_queries" {
  count = var.enable_scheduled_query_slot_reservation ? 1 : 0

  project           = var.project_id
  location          = var.dataset_location
  name              = var.scheduled_query_reservation_id
  slot_capacity     = var.scheduled_query_reservation_slots
  edition           = var.scheduled_query_reservation_edition
  ignore_idle_slots = true

  autoscale {
    max_slots = var.scheduled_query_reservation_autoscale_max_slots
  }

  lifecycle {
    precondition {
      condition     = var.scheduled_query_reservation_edition != "STANDARD" || var.scheduled_query_reservation_slots == 0
      error_message = "BigQuery STANDARD edition reservations do not support baseline slots; set scheduled_query_reservation_slots = 0 or use ENTERPRISE / ENTERPRISE_PLUS."
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_reservation_assignment" "scheduled_queries" {
  count = var.enable_scheduled_query_slot_reservation ? 1 : 0

  project     = var.project_id
  location    = var.dataset_location
  reservation = google_bigquery_reservation.scheduled_queries[0].id
  assignee    = "projects/${var.scheduled_query_reservation_assignee_project_id != "" ? var.scheduled_query_reservation_assignee_project_id : var.project_id}"
  job_type    = "QUERY"
}
