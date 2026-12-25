variable "kubeconfig_path" {
  type    = string
  default = "~/.kube/config"
}

variable "namespace" {
  type    = string
  default = "hookrelay-prod"
}

variable "image_tag" {
  type    = string
  default = "1.0.0"
}
