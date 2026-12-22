variable "region" {
  description = "AWS region. Prices in deploy/README.md are for us-east-1."
  type        = string
  default     = "us-east-1"
}

variable "instance_type" {
  description = "4 vCPU / 16 GiB: the size the benchmarks in docs/benchmarks.md ran on."
  type        = string
  default     = "t3.xlarge"
}

variable "root_volume_gb" {
  description = "Docker images (~5 GB), Kafka (1 day retention), InfluxDB, checkpoints."
  type        = number
  default     = 50
}

variable "admin_cidr" {
  description = "Your IP in CIDR form (e.g. 203.0.113.7/32). Only this address can SSH in."
  type        = string
  validation {
    condition     = can(cidrhost(var.admin_cidr, 0)) && var.admin_cidr != "0.0.0.0/0"
    error_message = "admin_cidr must be a CIDR and not 0.0.0.0/0."
  }
}

variable "ssh_public_key" {
  description = "Contents of your SSH public key (e.g. file(\"~/.ssh/id_ed25519.pub\"))."
  type        = string
}

variable "repo_url" {
  description = "Repository to clone on the VM."
  type        = string
  default     = "https://github.com/preethikachennareddy/nurse-stress-prediction.git"
}

variable "repo_ref" {
  description = "Branch or tag to deploy (git clone --branch)."
  type        = string
  default     = "main"
}
