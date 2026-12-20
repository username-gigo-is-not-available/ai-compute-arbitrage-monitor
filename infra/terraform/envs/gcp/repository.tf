resource "google_artifact_registry_repository" "image_repository" {
  repository_id = var.ar_repository_name
  location      = var.region
  format        = "DOCKER"
  description   = "Dataproc Serverless custom container images"

  # A dry run only logs what it would delete
  cleanup_policy_dry_run = var.image_cleanup_dry_run

  # One docker push stores 3 versions (the index and its 2 manifests), so 9 versions are the last 3 pushes
  cleanup_policies {
    id     = "keep-last-3-pushes"
    action = "KEEP"
    most_recent_versions {
      keep_count = 9
    }
  }
  cleanup_policies {
    id     = "delete-the-rest"
    action = "DELETE"
    condition {
      tag_state = "ANY"
    }
  }

  depends_on = [google_project_service.enabled_services["artifact_registry"]]
}
