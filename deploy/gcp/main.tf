terraform {
  required_version = ">= 1.6.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
}

variable "project_id" {
  type = string
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "image_url" {
  type        = string
  description = "Artifact Registry image URL built from the root Dockerfile"
}

variable "clickhouse_host" {
  type = string
}

provider "google" {
  project = var.project_id
  region  = var.region
}

resource "google_cloud_run_v2_service" "anomaly_api" {
  name     = "otel-anomaly-api"
  location = var.region

  template {
    scaling {
      min_instance_count = 0
      max_instance_count = 3
    }

    containers {
      image = var.image_url

      ports {
        container_port = 8080
      }

      env {
        name  = "CLICKHOUSE_HOST"
        value = var.clickhouse_host
      }
      env {
        name  = "CLICKHOUSE_HTTP_PORT"
        value = "8443"
      }
      env {
        name  = "CLICKHOUSE_DATABASE"
        value = "otel"
      }
      env {
        name  = "FORECAST_MODEL"
        value = "statistical"
      }
      env {
        name = "CLICKHOUSE_PASSWORD"
        value_source {
          secret_key_ref {
            secret  = "clickhouse-password"
            version = "latest"
          }
        }
      }
      env {
        name = "API_KEY"
        value_source {
          secret_key_ref {
            secret  = "anomaly-api-key"
            version = "latest"
          }
        }
      }
    }
  }
}

resource "google_cloud_run_v2_job" "anomaly_detector" {
  name     = "otel-anomaly-detector"
  location = var.region

  template {
    template {
      containers {
        image   = var.image_url
        command = ["python", "-m", "detector.runner", "--once"]

        env {
          name  = "CLICKHOUSE_HOST"
          value = var.clickhouse_host
        }
        env {
          name  = "CLICKHOUSE_HTTP_PORT"
          value = "8443"
        }
        env {
          name  = "CLICKHOUSE_DATABASE"
          value = "otel"
        }
        env {
          name  = "FORECAST_MODEL"
          value = "statistical"
        }
        env {
          name = "CLICKHOUSE_PASSWORD"
          value_source {
            secret_key_ref {
              secret  = "clickhouse-password"
              version = "latest"
            }
          }
        }
      }
    }
  }
}

output "api_url" {
  value = google_cloud_run_v2_service.anomaly_api.uri
}
