# ── Daily ingest (ADR-028) ─────────────────────────────────────────────────────

locals {
  scheduled_datasets = {
    compute_offers    = "compute-offers"
    exchange_rates    = "exchange-rates"
    clore_ai_machines = "clore-ai-machines"
  }
}

resource "google_service_account" "ingest_scheduler_sa" {
  account_id   = "ingest-scheduler-sa"
  display_name = "Ingest Scheduler Service Account"
}

# On the python job only, and only to start it; WithOverrides because each run passes its own args
resource "google_cloud_run_v2_job_iam_member" "scheduler_starts_python_job" {
  name     = google_cloud_run_v2_job.python.name
  location = google_cloud_run_v2_job.python.location
  role     = "roles/run.jobsExecutorWithOverrides"
  member   = "serviceAccount:${google_service_account.ingest_scheduler_sa.email}"
}

resource "google_cloud_scheduler_job" "daily_ingest" {
  for_each = local.scheduled_datasets
  name     = "daily-ingest-${each.value}"
  region   = var.region

  schedule = var.ingest_schedule
  # Not a variable: the Vast.ai quota day and our snapshot day are both UTC
  time_zone = "Etc/UTC"

  http_target {
    http_method = "POST"
    uri         = "https://run.googleapis.com/v2/${google_cloud_run_v2_job.python.id}:run"
    headers     = { "Content-Type" = "application/json" }
    body = base64encode(jsonencode({
      overrides = { containerOverrides = [{ args = ["ingest.main", each.key] }] }
    }))

    oauth_token {
      service_account_email = google_service_account.ingest_scheduler_sa.email
    }
  }

  depends_on = [
    google_project_service.enabled_services["scheduler"],
    google_cloud_run_v2_job_iam_member.scheduler_starts_python_job,
  ]
}
