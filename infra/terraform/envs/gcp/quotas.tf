# Queries past this are refused until the next day, so a month stays under BigQuery's free 1 TiB: 31 x 30 GiB = 930 GiB
resource "google_cloud_quotas_quota_preference" "bigquery_query_usage_per_day" {
  provider = google.with_quota_project
  parent   = "projects/${var.project_id}"
  name     = "bigquery-query-usage-per-day"
  service  = "bigquery.googleapis.com"
  quota_id = "QueryUsagePerDay"

  quota_config {
    preferred_value = 30 * 1024 # MiB
  }

  # The default is 200 TiB; Google asks to confirm any decrease over 10%
  ignore_safety_checks = "QUOTA_DECREASE_PERCENTAGE_TOO_HIGH"

  depends_on = [google_project_service.enabled_services["cloud_quotas"]]
}
