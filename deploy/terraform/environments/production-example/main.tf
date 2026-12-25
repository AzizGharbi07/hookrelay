module "ns" {
  source            = "../../modules/namespace-security"
  namespace         = var.namespace
  environment       = "production"
  max_cpu_limits    = "32"
  max_memory_limits = "32Gi"
}

module "hookrelay" {
  source               = "../../modules/hookrelay-release"
  namespace            = module.ns.namespace
  chart_path           = "${path.module}/../../../helm/hookrelay"
  values_files         = ["${path.module}/../../../helm/hookrelay/values.yaml"]
  image_tag            = var.image_tag
  api_min_replicas     = 3
  api_max_replicas     = 20
  worker_min_replicas  = 4
  worker_max_replicas  = 30
  bundled_dependencies = false
}
