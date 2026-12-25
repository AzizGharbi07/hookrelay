resource "random_password" "postgres" {
  length  = 24
  special = false
}

resource "random_password" "bootstrap_api_key" {
  length  = 32
  special = false
}

resource "helm_release" "hookrelay" {
  name       = var.release_name
  namespace  = var.namespace
  chart      = var.chart_path
  values     = [for f in var.values_files : file(f)]
  wait       = true
  timeout    = 180

  set {
    name  = "api.image.tag"
    value = var.image_tag
  }
  set {
    name  = "worker.image.tag"
    value = var.image_tag
  }
  set {
    name  = "api.hpa.minReplicas"
    value = tostring(var.api_min_replicas)
  }
  set {
    name  = "api.hpa.maxReplicas"
    value = tostring(var.api_max_replicas)
  }
  set {
    name  = "worker.hpa.minReplicas"
    value = tostring(var.worker_min_replicas)
  }
  set {
    name  = "worker.hpa.maxReplicas"
    value = tostring(var.worker_max_replicas)
  }
  set {
    name  = "dependencies.bundled.enabled"
    value = tostring(var.bundled_dependencies)
  }
  set_sensitive {
    name  = "secrets.postgresPassword"
    value = random_password.postgres.result
  }
  set_sensitive {
    name  = "secrets.postgresDSN"
    value = "postgres://hookrelay:${random_password.postgres.result}@${var.release_name}-postgres:5432/hookrelay?sslmode=disable"
  }
  set_sensitive {
    name  = "secrets.bootstrapAPIKey"
    value = "hrk_${random_password.bootstrap_api_key.result}"
  }
}
