# ── Email when a python job run fails ──────────────────────────────────────────

resource "google_monitoring_notification_channel" "email" {
  display_name = "Pipeline alerts"
  type         = "email"
  labels       = { email_address = var.alert_email }

  depends_on = [google_project_service.enabled_services["monitoring"]]
}

resource "google_monitoring_alert_policy" "python_job_failed" {
  display_name          = "Python Cloud Run job failed"
  combiner              = "OR"
  notification_channels = [google_monitoring_notification_channel.email.id]

  conditions {
    display_name = "A run failed"
    condition_prometheus_query_language {
      query               = <<-EOT
        sum(increase(run_googleapis_com:job_completed_execution_count{
          monitored_resource="cloud_run_job",
          job_name="${google_cloud_run_v2_job.python.name}",
          result="failed"
        }[5m])) > 0
      EOT
      duration            = "0s"
      evaluation_interval = "60s"
    }
  }
}
