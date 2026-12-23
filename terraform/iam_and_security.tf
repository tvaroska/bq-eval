# Dedicated Service Accounts, Least-Privilege Dataset IAM, Data Access Audit Logs,
# Opt-In Authorized View Bindings, and Opt-In VPC Service Controls Perimeter (G-01 / ADR-077).

locals {
  audit_log_services = toset([
    "bigquery.googleapis.com",
    "storage.googleapis.com",
    "cloudkms.googleapis.com",
  ])

  # Mirrors `build_gold_view_authorizations` in `bq_eval/deploy/engine/silver_deploy.py`.
  gold_staged_authorized_views = toset([
    "v_staged_trace_eval",
    "v_staged_outcomes",
    "v_staged_outcome_traces",
  ])
  gold_internal_authorized_views = toset([
    "v_staged_trace_eval",
    "v_staged_outcomes",
    "v_staged_outcome_traces",
    "v_eval_verdicts_text_free",
    "v_gold_worm_snapshot_candidates",
  ])

  # Region-scoped deterministic account ID prevents collisions when multiple regional roots target one Hub project.
  handoff_transfer_account_id = "bq-eval-xfer-${substr(md5(local.effective_source_region), 0, 8)}"

  # Static map keys guarantee plan-time determinism even when adopting existing datasets in co-located mode.
  # Open Staging SA must NEVER receive grants on silver_restricted, silver_internal, or agent_eval_internal.
  open_staging_viewer_datasets = {
    silver_open = var.silver_open_dataset_id
    silver_ref  = var.silver_ref_dataset_id
  }
  open_staging_editor_datasets = {
    eval    = local.effective_eval_dataset_id
    handoff = local.effective_eval_handoff_dataset_id
  }

  restricted_staging_viewer_datasets = {
    silver_open       = var.silver_open_dataset_id
    silver_ref        = var.silver_ref_dataset_id
    silver_restricted = var.silver_restricted_dataset_id
    silver_internal   = var.silver_internal_dataset_id
    eval              = local.effective_eval_dataset_id
  }
  restricted_staging_editor_datasets = {
    eval_internal = local.effective_eval_internal_dataset_id
    handoff       = local.effective_eval_handoff_dataset_id
  }

  judge_viewer_datasets = {
    silver_open       = var.silver_open_dataset_id
    silver_ref        = var.silver_ref_dataset_id
    silver_restricted = var.silver_restricted_dataset_id
  }
  judge_editor_datasets = {
    eval          = local.effective_eval_dataset_id
    eval_internal = local.effective_eval_internal_dataset_id
  }

  vpc_sc_perimeter_resources = (
    var.project_number != ""
    ? distinct(concat(
      ["projects/${var.project_number}"],
      [for n in var.vpc_sc_additional_project_numbers : "projects/${n}"],
    ))
    : []
  )
}

# ---------------------------------------------------------------------------
# 1. Dedicated Operational Service Accounts (Split-SA + Judge + Hub Transfer)
# ---------------------------------------------------------------------------

resource "google_service_account" "open_staging" {
  count = local.create_open_staging_sa ? 1 : 0

  project      = var.project_id
  account_id   = "bq-eval-open-staging"
  display_name = "BQ Eval Open Staging SA"
  description  = "Runs refresh_gold_open_staging over text-free silver_open/silver_ref into agent_eval and agent_eval_handoff; zero access to restricted datasets."

  depends_on = [google_project_service.apis]
}

resource "google_service_account" "restricted_staging" {
  count = local.create_restricted_staging_sa ? 1 : 0

  project      = var.project_id
  account_id   = "bq-eval-restricted-staging"
  display_name = "BQ Eval Restricted Staging SA"
  description  = "Runs refresh_gold_restricted_staging from Silver restricted TVFs into agent_eval_internal and text-free hand-off aggregates."

  depends_on = [google_project_service.apis]
}

resource "google_service_account" "judge" {
  count = local.create_judge_sa ? 1 : 0

  project      = var.project_id
  account_id   = "bq-eval-judge"
  display_name = "BQ Eval Quota-Guarded Judge SA"
  description  = "Runs daily quota-guarded BigQuery AI.GENERATE_TABLE judge evaluations over regional Silver payloads via Vertex AI connection."

  depends_on = [google_project_service.apis]
}

resource "google_service_account" "handoff_transfer" {
  count = local.create_handoff_transfer_sa ? 1 : 0

  project      = var.hub_project_id
  account_id   = local.handoff_transfer_account_id
  display_name = "BQ Eval Hub Hand-Off Transfer SA (${local.effective_source_region})"
  description  = "Reads regional agent_eval_handoff ONLY (zero access to agent_eval, agent_eval_internal, or silver_*) and writes Hub hub_handoff_dataset_id."
}

# ---------------------------------------------------------------------------
# 2. Additive Project & Connection IAM (Least Privilege)
# ---------------------------------------------------------------------------

resource "google_project_iam_member" "open_staging_job_user" {
  count = var.manage_dataset_iam && local.has_open_staging_sa ? 1 : 0

  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${local.effective_open_staging_sa_email}"
}

resource "google_project_iam_member" "restricted_staging_job_user" {
  count = var.manage_dataset_iam && local.has_restricted_staging_sa ? 1 : 0

  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${local.effective_restricted_staging_sa_email}"
}

resource "google_project_iam_member" "judge_job_user" {
  count = var.manage_dataset_iam && local.has_judge_sa ? 1 : 0

  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${local.effective_judge_sa_email}"
}

resource "google_bigquery_connection_iam_member" "judge_connection_user" {
  count = var.manage_dataset_iam && local.has_judge_sa ? 1 : 0

  project       = var.project_id
  location      = var.vertex_connection_location
  connection_id = var.vertex_connection_id
  role          = "roles/bigquery.connectionUser"
  member        = "serviceAccount:${local.effective_judge_sa_email}"

  depends_on = [google_bigquery_connection.vertex_ai]
}

resource "google_project_iam_member" "handoff_transfer_hub_job_user" {
  count = var.manage_dataset_iam && var.hub_project_id != "" && local.has_handoff_transfer_sa ? 1 : 0

  project = var.hub_project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${local.effective_handoff_transfer_sa_email}"
}

# Create-only GCS WORM grant: archiver can write immutable objects but never delete or overwrite.
resource "google_storage_bucket_iam_member" "worm_archiver_creator" {
  count = var.manage_dataset_iam && var.enable_scheduled_worm_archive && local.has_restricted_staging_sa ? 1 : 0

  bucket = local.resolved_worm_bucket_name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${local.effective_restricted_staging_sa_email}"

  depends_on = [google_storage_bucket.gold_worm_archive]
}

# ---------------------------------------------------------------------------
# 3. Additive Least-Privilege BigQuery Dataset IAM (Split-SA Isolation)
# ---------------------------------------------------------------------------

resource "google_bigquery_dataset_iam_member" "open_staging_viewer" {
  for_each = var.manage_dataset_iam && local.has_open_staging_sa ? local.open_staging_viewer_datasets : {}

  project    = var.project_id
  dataset_id = each.value
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${local.effective_open_staging_sa_email}"

  depends_on = [google_bigquery_dataset.silver]
}

resource "google_bigquery_dataset_iam_member" "open_staging_editor" {
  for_each = var.manage_dataset_iam && local.has_open_staging_sa ? local.open_staging_editor_datasets : {}

  project    = var.project_id
  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.effective_open_staging_sa_email}"

  depends_on = [
    google_bigquery_dataset.agent_eval,
    google_bigquery_dataset.agent_eval_handoff,
  ]
}

resource "google_bigquery_dataset_iam_member" "restricted_staging_viewer" {
  for_each = var.manage_dataset_iam && local.has_restricted_staging_sa ? local.restricted_staging_viewer_datasets : {}

  project    = var.project_id
  dataset_id = each.value
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${local.effective_restricted_staging_sa_email}"

  depends_on = [
    google_bigquery_dataset.silver,
    google_bigquery_dataset.agent_eval,
  ]
}

resource "google_bigquery_dataset_iam_member" "restricted_staging_editor" {
  for_each = var.manage_dataset_iam && local.has_restricted_staging_sa ? local.restricted_staging_editor_datasets : {}

  project    = var.project_id
  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.effective_restricted_staging_sa_email}"

  depends_on = [
    google_bigquery_dataset.agent_eval_internal,
    google_bigquery_dataset.agent_eval_handoff,
  ]
}

resource "google_bigquery_dataset_iam_member" "judge_viewer" {
  for_each = var.manage_dataset_iam && local.has_judge_sa ? local.judge_viewer_datasets : {}

  project    = var.project_id
  dataset_id = each.value
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${local.effective_judge_sa_email}"

  depends_on = [google_bigquery_dataset.silver]
}

resource "google_bigquery_dataset_iam_member" "judge_editor" {
  for_each = var.manage_dataset_iam && local.has_judge_sa ? local.judge_editor_datasets : {}

  project    = var.project_id
  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.effective_judge_sa_email}"

  depends_on = [
    google_bigquery_dataset.agent_eval,
    google_bigquery_dataset.agent_eval_internal,
  ]
}

# Hub transfer SA reads regional agent_eval_handoff ONLY (zero grants on agent_eval, agent_eval_internal, or silver_*).
resource "google_bigquery_dataset_iam_member" "handoff_transfer_regional_viewer" {
  count = var.manage_dataset_iam && var.hub_project_id != "" && local.has_handoff_transfer_sa ? 1 : 0

  project    = var.project_id
  dataset_id = local.effective_eval_handoff_dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${local.effective_handoff_transfer_sa_email}"

  depends_on = [google_bigquery_dataset.agent_eval_handoff]
}

resource "google_bigquery_dataset_iam_member" "handoff_transfer_hub_editor" {
  count = var.manage_dataset_iam && var.hub_project_id != "" && local.has_handoff_transfer_sa ? 1 : 0

  project    = var.hub_project_id
  dataset_id = var.hub_handoff_dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.effective_handoff_transfer_sa_email}"
}

# Optional per-tier isolated workflow_events writer grants.
resource "google_bigquery_dataset_iam_member" "workflow_events_sor_writers" {
  for_each = var.manage_dataset_iam ? toset(var.workflow_events_sor_writer_members) : toset([])

  project    = var.project_id
  dataset_id = local.effective_workflow_events_sor_dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = each.value

  depends_on = [
    google_bigquery_dataset.silver,
    google_bigquery_dataset.workflow_events_landing,
  ]
}

resource "google_bigquery_dataset_iam_member" "workflow_events_platform_writers" {
  for_each = var.manage_dataset_iam ? toset(var.workflow_events_platform_writer_members) : toset([])

  project    = var.project_id
  dataset_id = local.effective_workflow_events_platform_dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = each.value

  depends_on = [
    google_bigquery_dataset.silver,
    google_bigquery_dataset.workflow_events_landing,
  ]
}

resource "google_bigquery_dataset_iam_member" "workflow_events_app_writers" {
  for_each = var.manage_dataset_iam ? toset(var.workflow_events_app_writer_members) : toset([])

  project    = var.project_id
  dataset_id = local.effective_workflow_events_app_dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = each.value

  depends_on = [
    google_bigquery_dataset.silver,
    google_bigquery_dataset.workflow_events_landing,
  ]
}

# Optional operator / BI read-only grants on open Gold datasets.
resource "google_bigquery_dataset_iam_member" "eval_readers" {
  for_each = var.manage_dataset_iam ? toset(var.eval_reader_members) : toset([])

  project    = var.project_id
  dataset_id = local.effective_eval_dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = each.value

  depends_on = [google_bigquery_dataset.agent_eval]
}

resource "google_bigquery_dataset_iam_member" "handoff_readers" {
  for_each = var.manage_dataset_iam ? toset(var.handoff_reader_members) : toset([])

  project    = var.project_id
  dataset_id = local.effective_eval_handoff_dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = each.value

  depends_on = [google_bigquery_dataset.agent_eval_handoff]
}

# ---------------------------------------------------------------------------
# 4. Opt-In Declarative Authorized Views (Enable Post-Bootstrap)
# ---------------------------------------------------------------------------

resource "google_bigquery_dataset_access" "gold_internal_authorized_views" {
  for_each = var.manage_authorized_views ? local.gold_internal_authorized_views : toset([])

  project    = var.project_id
  dataset_id = local.effective_eval_internal_dataset_id

  view {
    project_id = var.project_id
    dataset_id = local.effective_eval_dataset_id
    table_id   = each.value
  }

  depends_on = [
    google_bigquery_dataset.agent_eval,
    google_bigquery_dataset.agent_eval_internal,
  ]
}

resource "google_bigquery_dataset_access" "silver_internal_authorized_views" {
  for_each = var.manage_authorized_views ? local.gold_staged_authorized_views : toset([])

  project    = var.project_id
  dataset_id = var.silver_internal_dataset_id

  view {
    project_id = var.project_id
    dataset_id = local.effective_eval_dataset_id
    table_id   = each.value
  }

  depends_on = [
    google_bigquery_dataset.agent_eval,
    google_bigquery_dataset.silver,
  ]
}

# ---------------------------------------------------------------------------
# 5. Cloud Audit Logs (Data Access: ADMIN_READ, DATA_READ, DATA_WRITE)
# ---------------------------------------------------------------------------

resource "google_project_iam_audit_config" "data_access" {
  for_each = local.effective_enable_data_access_audits ? local.audit_log_services : toset([])

  project = var.project_id
  service = each.value

  audit_log_config {
    log_type         = "ADMIN_READ"
    exempted_members = length(var.audit_log_exempted_members) > 0 ? var.audit_log_exempted_members : null
  }

  audit_log_config {
    log_type         = "DATA_READ"
    exempted_members = length(var.audit_log_exempted_members) > 0 ? var.audit_log_exempted_members : null
  }

  audit_log_config {
    log_type         = "DATA_WRITE"
    exempted_members = length(var.audit_log_exempted_members) > 0 ? var.audit_log_exempted_members : null
  }

  depends_on = [google_project_service.apis]
}

# ---------------------------------------------------------------------------
# 6. Opt-In VPC Service Controls Perimeter (Dry-Run or Enforced)
# ---------------------------------------------------------------------------

resource "google_access_context_manager_service_perimeter" "bq_eval" {
  count = var.enable_vpc_sc_perimeter ? 1 : 0

  parent                    = "accessPolicies/${var.vpc_sc_access_policy_id}"
  name                      = "accessPolicies/${var.vpc_sc_access_policy_id}/servicePerimeters/${var.vpc_sc_perimeter_name}"
  title                     = var.vpc_sc_perimeter_title
  perimeter_type            = "PERIMETER_TYPE_REGULAR"
  use_explicit_dry_run_spec = var.vpc_sc_dry_run

  dynamic "spec" {
    for_each = var.vpc_sc_dry_run ? [1] : []
    content {
      resources           = local.vpc_sc_perimeter_resources
      restricted_services = var.vpc_sc_restricted_services
      access_levels       = var.vpc_sc_access_levels

      vpc_accessible_services {
        enable_restriction = true
        allowed_services   = ["RESTRICTED-SERVICES"]
      }

      dynamic "ingress_policies" {
        for_each = length(var.vpc_sc_ingress_identities) > 0 ? [1] : []
        content {
          ingress_from {
            identities = var.vpc_sc_ingress_identities

            dynamic "sources" {
              for_each = length(var.vpc_sc_ingress_source_project_numbers) > 0 ? var.vpc_sc_ingress_source_project_numbers : ["*"]
              content {
                access_level = sources.value == "*" ? "*" : null
                resource     = sources.value == "*" ? null : "projects/${sources.value}"
              }
            }
          }
          ingress_to {
            resources = local.vpc_sc_perimeter_resources
            operations {
              service_name = "bigquery.googleapis.com"
              method_selectors {
                method = "*"
              }
            }
          }
        }
      }

      dynamic "egress_policies" {
        for_each = length(var.vpc_sc_egress_target_project_numbers) > 0 ? [1] : []
        content {
          egress_from {
            identities    = length(var.vpc_sc_egress_identities) > 0 ? var.vpc_sc_egress_identities : null
            identity_type = length(var.vpc_sc_egress_identities) == 0 ? "ANY_SERVICE_ACCOUNT" : null
          }
          egress_to {
            resources = [for n in var.vpc_sc_egress_target_project_numbers : "projects/${n}"]
            operations {
              service_name = "bigquery.googleapis.com"
              method_selectors {
                method = "*"
              }
            }
            operations {
              service_name = "storage.googleapis.com"
              method_selectors {
                method = "*"
              }
            }
          }
        }
      }
    }
  }

  dynamic "status" {
    for_each = var.vpc_sc_dry_run ? [] : [1]
    content {
      resources           = local.vpc_sc_perimeter_resources
      restricted_services = var.vpc_sc_restricted_services
      access_levels       = var.vpc_sc_access_levels

      vpc_accessible_services {
        enable_restriction = true
        allowed_services   = ["RESTRICTED-SERVICES"]
      }

      dynamic "ingress_policies" {
        for_each = length(var.vpc_sc_ingress_identities) > 0 ? [1] : []
        content {
          ingress_from {
            identities = var.vpc_sc_ingress_identities

            dynamic "sources" {
              for_each = length(var.vpc_sc_ingress_source_project_numbers) > 0 ? var.vpc_sc_ingress_source_project_numbers : ["*"]
              content {
                access_level = sources.value == "*" ? "*" : null
                resource     = sources.value == "*" ? null : "projects/${sources.value}"
              }
            }
          }
          ingress_to {
            resources = local.vpc_sc_perimeter_resources
            operations {
              service_name = "bigquery.googleapis.com"
              method_selectors {
                method = "*"
              }
            }
          }
        }
      }

      dynamic "egress_policies" {
        for_each = length(var.vpc_sc_egress_target_project_numbers) > 0 ? [1] : []
        content {
          egress_from {
            identities    = length(var.vpc_sc_egress_identities) > 0 ? var.vpc_sc_egress_identities : null
            identity_type = length(var.vpc_sc_egress_identities) == 0 ? "ANY_SERVICE_ACCOUNT" : null
          }
          egress_to {
            resources = [for n in var.vpc_sc_egress_target_project_numbers : "projects/${n}"]
            operations {
              service_name = "bigquery.googleapis.com"
              method_selectors {
                method = "*"
              }
            }
            operations {
              service_name = "storage.googleapis.com"
              method_selectors {
                method = "*"
              }
            }
          }
        }
      }
    }
  }

  lifecycle {
    precondition {
      condition     = var.vpc_sc_access_policy_id != "" && var.project_number != ""
      error_message = "enable_vpc_sc_perimeter = true requires non-empty vpc_sc_access_policy_id and project_number."
    }
  }

  depends_on = [google_project_service.apis]
}
