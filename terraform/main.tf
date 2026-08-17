terraform {
  required_version = ">= 1.5.0"
  required_providers {
    local = {
      source  = "hashicorp/local"
      version = "~> 2.4"
    }
  }
}

variable "cluster_nodes" {
  type        = list(string)
  description = "IP addresses of KV store cluster nodes"
  default     = ["10.119.2.11", "10.119.2.14", "10.119.2.10"]
}

variable "storage_path" {
  type        = string
  description = "Data storage root path on bare-metal servers"
  default     = "/var/lib/kvstore"
}

output "cluster_inventory" {
  value = {
    nodes        = var.cluster_nodes
    storage_root = var.storage_path
  }
}
