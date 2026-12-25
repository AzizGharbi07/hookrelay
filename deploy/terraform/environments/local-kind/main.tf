module "ns" {
  source      = "../../modules/namespace-security"
  namespace   = var.namespace
  environment = "local-kind"
}

module "hookrelay" {
  source               = "../../modules/hookrelay-release"
  namespace            = module.ns.namespace
  chart_path           = "${path.module}/../../../helm/hookrelay"
  values_files         = ["${path.module}/../../../helm/hookrelay/values-kind.yaml"]
  image_tag            = "ci"
  api_min_replicas     = 1
  api_max_replicas     = 3
  worker_min_replicas  = 1
  worker_max_replicas  = 3
  bundled_dependencies = true
}
