output "release_name" {
  value = helm_release.hookrelay.name
}

output "release_status" {
  value = helm_release.hookrelay.status
}
