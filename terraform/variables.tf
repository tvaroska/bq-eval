variable "project_id" {
  description = "Target GCP project ID for BQ Eval & FinOps."
  type        = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be a valid 6-30 character lowercase GCP project ID."
  }
}

variable "region" {
  description = "Primary GCP region for single-bucket storage and regional resources."
  type        = string
  default     = "us-central1"
}

variable "dataset_location" {
  description = "BigQuery location for the evaluation dataset and scheduled queries (e.g., US or us-central1)."
  type        = string
  default     = "US"
}

variable "eval_dataset_id" {
  description = "BigQuery dataset ID hosting agent_eval tables and views."
  type        = string
  default     = "agent_eval"
  validation {
    condition     = can(regex("^[a-zA-Z_][a-zA-Z0-9_]{0,127}$", var.eval_dataset_id))
    error_message = "eval_dataset_id must be a valid BigQuery dataset identifier."
  }
}

variable "eval_internal_dataset_id" {
  description = "Hidden BigQuery dataset ID hosting trace/outcome-grain restricted Gold staging tables accessed only via Authorized Views."
  type        = string
  default     = "agent_eval_internal"
  validation {
    condition     = can(regex("^[a-zA-Z_][a-zA-Z0-9_]{0,127}$", var.eval_internal_dataset_id))
    error_message = "eval_internal_dataset_id must be a valid BigQuery dataset identifier."
  }
}

variable "eval_handoff_dataset_id" {
  description = "Dedicated text-free BigQuery dataset ID hosting region-to-hub Gold hand-off tables; the only regional dataset the Hub transfer reads."
  type        = string
  default     = "agent_eval_handoff"
  validation {
    condition     = can(regex("^[a-zA-Z_][a-zA-Z0-9_]{0,127}$", var.eval_handoff_dataset_id))
    error_message = "eval_handoff_dataset_id must be a valid BigQuery dataset identifier."
  }
}

variable "source_region" {
  description = "Regional perimeter identifier stamped onto hand-off rows (defaults to var.region when empty)."
  type        = string
  default     = ""
  validation {
    condition     = var.source_region == "" || can(regex("^[a-zA-Z0-9_-]{2,32}$", var.source_region))
    error_message = "source_region must be empty or 2-32 alphanumeric, hyphen, or underscore characters."
  }
}

variable "hub_project_id" {
  description = "Optional consolidated Gold Hub GCP project ID; when set, provisions the scheduled per-region hand-off transfer query."
  type        = string
  default     = ""
  validation {
    condition     = var.hub_project_id == "" || can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.hub_project_id))
    error_message = "hub_project_id must be empty or a valid 6-30 character lowercase GCP project ID."
  }
}

variable "hub_handoff_dataset_id" {
  description = "Target hand-off dataset ID inside hub_project_id."
  type        = string
  default     = "agent_eval_handoff"
  validation {
    condition     = can(regex("^[a-zA-Z_][a-zA-Z0-9_]{0,127}$", var.hub_handoff_dataset_id))
    error_message = "hub_handoff_dataset_id must be a valid BigQuery dataset identifier."
  }
}

variable "handoff_transfer_schedule" {
  description = "BigQuery Data Transfer schedule expression for per-region hand-off transfers into hub_project_id."
  type        = string
  default     = "every 15 minutes"
}

variable "handoff_transfer_service_account_email" {
  description = "Optional service account email running the scheduled per-region hand-off transfer query. In the regional project it needs BigQuery read on the hand-off dataset (eval_handoff_dataset_id) only, never on agent_eval, silver_ref or silver_open; in the Hub project it needs write on hub_handoff_dataset_id."
  type        = string
  default     = ""
}

variable "handoff_active_window_hours" {
  description = "Rolling active-window hours replaced on the Gold Hub for verdicts, BQ query jobs, and 1-minute burst metrics."
  type        = number
  default     = 720
  validation {
    condition     = var.handoff_active_window_hours >= 1 && floor(var.handoff_active_window_hours) == var.handoff_active_window_hours
    error_message = "handoff_active_window_hours must be an integer >= 1."
  }
}

variable "handoff_staleness_minutes" {
  description = "Minutes of silence after which v_hub_handoff_health and v_regional_handoff_staging_health report STALLED (default 120: two missed 60m transfer windows)."
  type        = number
  default     = 120
  validation {
    condition     = var.handoff_staleness_minutes >= 1 && floor(var.handoff_staleness_minutes) == var.handoff_staleness_minutes
    error_message = "handoff_staleness_minutes must be an integer >= 1."
  }
}

variable "hub_expected_regions" {
  description = "Optional list of source_region identifiers expected by v_hub_handoff_health so regions that never staged appear as NEVER_STAGED (empty by default)."
  type        = list(string)
  default     = []
  validation {
    condition     = alltrue([for r in var.hub_expected_regions : can(regex("^[a-zA-Z0-9_-]{2,32}$", r))])
    error_message = "Every hub_expected_regions entry must be 2-32 alphanumeric, hyphen, or underscore characters."
  }
}

variable "manage_apis" {
  description = "Whether this module enables required Google Cloud APIs (set false when APIs are managed externally)."
  type        = bool
  default     = true
}

variable "create_shared_bucket" {
  description = "Create the single project-scoped GCS bucket (gs://<project_id>) when true; adopt existing via data lookup when false."
  type        = bool
  default     = true
}

variable "shared_bucket_name" {
  description = "Override GCS bucket name (defaults to var.project_id per single-bucket-per-project convention)."
  type        = string
  default     = ""
}

variable "payload_prefix" {
  description = "Object prefix inside the shared GCS bucket for GenAI completion payloads (must be non-empty)."
  type        = string
  default     = "bq-eval/"
  validation {
    condition     = trim(var.payload_prefix, "/") != "" && !strcontains(var.payload_prefix, "..")
    error_message = "payload_prefix must be non-empty so GCS lifecycle matches_prefix is never unscoped."
  }
}

variable "payload_retention_days" {
  description = "Lifecycle retention age in days applied strictly to payload_prefix objects."
  type        = number
  default     = 90
}

variable "enable_payload_lifecycle_delete" {
  description = "Enable the Delete lifecycle rule on payload_prefix (set false or use a disjoint silver_shape3_prefix when storing WORM/regulated Shape-3 objects)."
  type        = bool
  default     = true
}

variable "create_eval_dataset" {
  description = "Create the agent_eval BigQuery dataset when true; adopt existing via data lookup when false."
  type        = bool
  default     = true
}

variable "create_vertex_connection" {
  description = "Create the BigQuery Cloud Resource connection for Vertex AI / BigLake when true; reuse existing when false."
  type        = bool
  default     = true
}

variable "vertex_connection_id" {
  description = "BigQuery Cloud Resource connection ID."
  type        = string
  default     = "vertex_ai_connection"
}

variable "vertex_connection_location" {
  description = "BigQuery location of the Cloud Resource connection."
  type        = string
  default     = "us"
}

variable "vertex_connection_service_account_email" {
  description = "Existing BigQuery connection service account email when create_vertex_connection = false."
  type        = string
  default     = ""
}

variable "create_shared_bucket_lister_role" {
  description = "Create minimal custom storage.objects.list role when true; reuse shared_bucket_lister_role_name when false."
  type        = bool
  default     = true
}

variable "create_logging_link" {
  description = "Enable _Default log analytics and create the obs_logs linked BigQuery dataset when true (set false when co-located stack already manages obs_logs)."
  type        = bool
  default     = true
}

variable "log_bucket_location" {
  description = "Location for the Cloud Logging analytics bucket and obs_logs linked dataset (defaults to var.region when empty; never defaults to global for data-residency safety)."
  type        = string
  default     = ""
  validation {
    condition     = var.log_bucket_location == "" || can(regex("^[a-zA-Z0-9_-]{2,32}$", var.log_bucket_location))
    error_message = "log_bucket_location must be empty or a valid Cloud Logging location (e.g. us-central1, europe-west1, or global)."
  }
}

variable "manage_default_log_retention" {
  description = "Opt-in flag to override _Default Cloud Logging bucket retention_days (false preserves existing project retention)."
  type        = bool
  default     = false
}

variable "default_log_retention_days" {
  description = "Retention days applied to _Default Cloud Logging bucket only when manage_default_log_retention = true."
  type        = number
  default     = 30
  validation {
    condition     = var.default_log_retention_days >= 1 && var.default_log_retention_days <= 3650
    error_message = "default_log_retention_days must be between 1 and 3650."
  }
}

variable "judge_transfer_service_account_email" {
  description = "Optional service account email used by BigQuery Data Transfer scheduled judge runs in non-interactive environments."
  type        = string
  default     = ""
}

variable "shared_bucket_lister_role_name" {
  description = "Existing custom storage.objects.list role resource name when create_shared_bucket_lister_role = false."
  type        = string
  default     = ""
}

variable "power_policy" {
  description = "Lifecycle hibernation policy (hibernate pauses scheduled judge queries at rest)."
  type        = string
  default     = "hibernate"
  validation {
    condition     = contains(["hibernate", "active", "scale-to-zero"], var.power_policy)
    error_message = "power_policy must be one of: hibernate, active, scale-to-zero."
  }
}

variable "enable_scheduled_judge" {
  description = "Provision the daily quota-guarded BigQuery scheduled query."
  type        = bool
  default     = true
}

variable "judge_schedule" {
  description = "BigQuery Data Transfer schedule expression for quota-guarded daily judging."
  type        = string
  default     = "every 24 hours"
}

variable "judge_rubric_id" {
  description = "Default 4-point ordinal rubric ID executed by the daily quota-guarded procedure."
  type        = string
  default     = "groundedness_4pt_v1"
  validation {
    condition     = can(regex("^[a-z][a-z0-9_]{2,63}$", var.judge_rubric_id))
    error_message = "judge_rubric_id must be a lowercase snake_case identifier (3-64 chars)."
  }
}

variable "judge_canary_sample_pct" {
  description = "Canary sampling percentage passed to run_daily_quota_guarded_judge."
  type        = number
  default     = 5
  validation {
    condition     = var.judge_canary_sample_pct >= 1 && var.judge_canary_sample_pct <= 100 && floor(var.judge_canary_sample_pct) == var.judge_canary_sample_pct
    error_message = "judge_canary_sample_pct must be an integer between 1 and 100."
  }
}

variable "judge_max_output_tokens" {
  description = "Max output token headroom passed to run_daily_quota_guarded_judge."
  type        = number
  default     = 2048
  validation {
    condition     = var.judge_max_output_tokens >= 64 && var.judge_max_output_tokens <= 65536 && floor(var.judge_max_output_tokens) == var.judge_max_output_tokens
    error_message = "judge_max_output_tokens must be an integer between 64 and 65536."
  }
}

variable "judge_thinking_level" {
  description = "Thinking level headroom (LOW, MEDIUM, HIGH) passed to run_daily_quota_guarded_judge."
  type        = string
  default     = "LOW"
  validation {
    condition     = contains(["LOW", "MEDIUM", "HIGH"], var.judge_thinking_level)
    error_message = "judge_thinking_level must be one of: LOW, MEDIUM, HIGH."
  }
}

variable "create_silver_datasets" {
  description = "Provision the four ADR-048 Silver datasets (silver_internal, silver_ref, silver_open, silver_restricted) and Hive BigLake shape3_payloads table."
  type        = bool
  default     = true
}

variable "silver_internal_dataset_id" {
  description = "BigQuery dataset ID for internal Silver spans, JCS UDF, unit_entitlements, and workflow_events copies."
  type        = string
  default     = "silver_internal"
}

variable "silver_ref_dataset_id" {
  description = "BigQuery dataset ID for SCD-2 Silver reference tables (app_registry, tools, skill_registry)."
  type        = string
  default     = "silver_ref"
}

variable "silver_open_dataset_id" {
  description = "BigQuery dataset ID for open text-free Silver views."
  type        = string
  default     = "silver_open"
}

variable "silver_restricted_dataset_id" {
  description = "BigQuery dataset ID for restricted Silver views and Shape-3 BigLake payloads."
  type        = string
  default     = "silver_restricted"
}

# Event landing datasets establish trust by landing place; writer IAM is granted outside base Terraform.
variable "workflow_events_sor_dataset_id" {
  description = "Optional BigQuery dataset ID where authoritative workflow_events_sor lands (defaults to silver_internal_dataset_id when empty). Writers: trusted system-of-record pipelines only; never application or gateway service accounts."
  type        = string
  default     = ""
  validation {
    condition     = var.workflow_events_sor_dataset_id == "" || can(regex("^[a-zA-Z_][a-zA-Z0-9_]{0,127}$", var.workflow_events_sor_dataset_id))
    error_message = "workflow_events_sor_dataset_id must be empty or a valid BigQuery dataset identifier."
  }
}

variable "workflow_events_platform_dataset_id" {
  description = "Optional BigQuery dataset ID where platform-control workflow_events_platform lands (defaults to silver_internal_dataset_id when empty). Writers: platform and gateway control planes only; never application runtimes."
  type        = string
  default     = ""
  validation {
    condition     = var.workflow_events_platform_dataset_id == "" || can(regex("^[a-zA-Z_][a-zA-Z0-9_]{0,127}$", var.workflow_events_platform_dataset_id))
    error_message = "workflow_events_platform_dataset_id must be empty or a valid BigQuery dataset identifier."
  }
}

variable "workflow_events_app_dataset_id" {
  description = "Optional BigQuery dataset ID where application workflow_events_app lands (defaults to silver_internal_dataset_id when empty). Writers: application runtimes emitting non-authoritative workflow and feedback events."
  type        = string
  default     = ""
  validation {
    condition     = var.workflow_events_app_dataset_id == "" || can(regex("^[a-zA-Z_][a-zA-Z0-9_]{0,127}$", var.workflow_events_app_dataset_id))
    error_message = "workflow_events_app_dataset_id must be empty or a valid BigQuery dataset identifier."
  }
}

variable "silver_shape3_prefix" {
  description = "Hive-partitioned GCS prefix for Shape-3 BigLake payload files (must be non-empty)."
  type        = string
  default     = "bq-eval/shape3/"
  validation {
    condition     = trim(var.silver_shape3_prefix, "/") != "" && !strcontains(var.silver_shape3_prefix, "..")
    error_message = "silver_shape3_prefix must be non-empty and free of '..'."
  }
}

variable "silver_shape3_format" {
  description = "BigLake source format for Shape-3 payloads (PARQUET, NEWLINE_DELIMITED_JSON, or ICEBERG)."
  type        = string
  default     = "NEWLINE_DELIMITED_JSON"
  validation {
    condition     = contains(["PARQUET", "NEWLINE_DELIMITED_JSON", "ICEBERG"], var.silver_shape3_format)
    error_message = "silver_shape3_format must be PARQUET, NEWLINE_DELIMITED_JSON, or ICEBERG."
  }
}

variable "silver_shape3_metadata_cache_mode" {
  description = "BigLake metadata cache mode for shape3_payloads (empty defaults to MANUAL when format is PARQUET; otherwise omitted)."
  type        = string
  default     = ""
  validation {
    condition     = contains(["", "MANUAL", "AUTOMATIC"], var.silver_shape3_metadata_cache_mode)
    error_message = "silver_shape3_metadata_cache_mode must be '', MANUAL, or AUTOMATIC."
  }
}

variable "silver_shape3_max_staleness" {
  description = "BigQuery max_staleness interval string applied when metadata_cache_mode is active (default: 30 minutes)."
  type        = string
  default     = "0-0 0 0:30:0"
}

variable "kms_key_name" {
  description = "Optional Cloud KMS key resource name for CMEK encryption on BigQuery Silver/Gold datasets (and GCS buckets when storage_kms_key_name is unset)."
  type        = string
  default     = ""
}

variable "storage_kms_key_name" {
  description = "Optional regional Cloud KMS key resource name for regional GCS buckets when dataset_location uses a multi-region KMS key."
  type        = string
  default     = ""
}

variable "deployment_profile" {
  description = "Deployment governance profile: sandbox (lien-free defaults for scratch teardowns) or regulated_prod (enforces locked GCS WORM retention and RTBF KMS keyring)."
  type        = string
  default     = "sandbox"
  validation {
    condition     = contains(["sandbox", "regulated_prod"], var.deployment_profile)
    error_message = "deployment_profile must be sandbox or regulated_prod."
  }
}

variable "enable_scheduled_gold_staging" {
  description = "Provision Split-SA Open and Restricted 15-minute Gold staging BigQuery Data Transfer schedules."
  type        = bool
  default     = true
}

variable "gold_staging_schedule" {
  description = "BigQuery Data Transfer schedule expression for Split-SA Open and Restricted Gold staging refreshes."
  type        = string
  default     = "every 15 minutes"
}

variable "open_staging_service_account_email" {
  description = "Optional Open-SA email running refresh_gold_open_staging over silver_open, silver_ref and agent_eval; it publishes 13 of the 18 hand-off tables (four open rollups and nine copies: verdicts, labels, query jobs, burst metrics, thresholds, four catalogues)."
  type        = string
  default     = ""
}

variable "restricted_staging_service_account_email" {
  description = "Optional Restricted-SA email running refresh_gold_restricted_staging into agent_eval_internal."
  type        = string
  default     = ""
}

variable "create_worm_archive_bucket" {
  description = "Provision the dedicated PII-free Gold WORM snapshot archive bucket with GCS Retention Policy (S-24)."
  type        = bool
  default     = true
}

variable "worm_archive_bucket_name" {
  description = "Override GCS bucket name for PII-free Gold WORM snapshots (defaults to <shared_bucket>-worm)."
  type        = string
  default     = ""
}

variable "worm_retention_seconds" {
  description = "Retention period in seconds for the Gold WORM snapshot archive bucket (default: 365 days)."
  type        = number
  default     = 31536000
  validation {
    condition     = var.worm_retention_seconds >= 86400
    error_message = "worm_retention_seconds must be at least 86400 seconds (1 day)."
  }
}

variable "lock_worm_retention" {
  description = "Opt-in irreversible GCS Object-Lock on the Gold WORM bucket (places a GCP project lien when true; default false)."
  type        = bool
  default     = false
}

variable "create_rtbf_kms_keyring" {
  description = "Opt-in Cloud KMS key ring and subject DEK template for per-subject RTBF crypto-shredding (S-24)."
  type        = bool
  default     = false
}

variable "deletion_protection" {
  description = "Protect dataset, table, and bucket contents from accidental destruction (defaults to true)."
  type        = bool
  default     = true
}

variable "iam_propagation_wait_duration" {
  description = "Wait duration after granting BigLake storage IAM to the connection SA before creating shape3_payloads (prevents first-run IAM propagation races)."
  type        = string
  default     = "30s"
  validation {
    condition     = can(regex("^[0-9]+(s|m)$", var.iam_propagation_wait_duration))
    error_message = "iam_propagation_wait_duration must be a non-negative seconds/minutes duration (e.g. '30s' or '0s')."
  }
}

variable "labels" {
  description = "Labels applied to provisioned GCP resources."
  type        = map(string)
  default = {
    managed_by = "terraform"
    workload   = "bq-eval"
  }
}
