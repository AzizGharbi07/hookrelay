variable "namespace" {
  type = string
}

variable "release_name" {
  type    = string
  default = "hookrelay"
}

variable "chart_path" {
  type = string
}

variable "values_files" {
  type    = list(string)
  default = []
}

variable "image_tag" {
  type    = string
  default = "0.4.0"
}

variable "api_min_replicas" {
  type    = number
  default = 2
}

variable "api_max_replicas" {
  type    = number
  default = 10
}

variable "worker_min_replicas" {
  type    = number
  default = 2
}

variable "worker_max_replicas" {
  type    = number
  default = 12
}

variable "bundled_dependencies" {
  type    = bool
  default = false
}
