resource "google_artifact_registry_repository" "image_repository" {
  repository_id = var.ar_repository_name
  location      = var.region
  format        = "DOCKER"
  description   = "Dataproc Serverless custom container images"

  # A dry run only logs what it would delete
  cleanup_policy_dry_run = var.image_cleanup_dry_run

  # One docker push stores 3 versions (the index and its 2 manifests), so count 3 per image
  cleanup_policies {
    id     = "keep-newest-images"
    action = "KEEP"
    most_recent_versions {
      keep_count = var.images_to_keep * 3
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
