terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "7.18.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# The Cloud Quotas API refuses a user's own login unless the request names the project it belongs to
provider "google" {
  alias                 = "with_quota_project"
  project               = var.project_id
  region                = var.region
  billing_project       = var.project_id
  user_project_override = true
}
