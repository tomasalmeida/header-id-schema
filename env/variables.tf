
variable "confluent_cloud_api_key" {
  description = "Confluent Cloud API Key (also referred as Cloud API ID)"
  type        = string
}

variable "confluent_cloud_api_secret" {
  description = "Confluent Cloud API Secret"
  type        = string
  sensitive   = true
}

variable "use_prefix" {
  description = "choose a prefix to all your resources"
  type        = string
}

variable "use_dedicated" {
  type    = bool
  default = false
}