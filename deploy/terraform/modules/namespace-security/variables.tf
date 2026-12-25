variable "namespace" {
  type        = string
  description = "Kubernetes namespace to create and harden."
}

variable "environment" {
  type        = string
  description = "Deployment environment label."
}

variable "max_cpu_limits" {
  type    = string
  default = "8"
}

variable "max_memory_limits" {
  type    = string
  default = "8Gi"
}
