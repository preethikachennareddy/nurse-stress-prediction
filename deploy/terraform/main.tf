# One VM running the whole docker compose stack, with Grafana public and read-only.
# Why one VM and not ECS/EKS/MSK: see deploy/README.md.

data "aws_vpc" "default" {
  default = true
}

data "aws_ami" "ubuntu" {
  most_recent = true
  owners      = ["099720109477"] # Canonical
  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }
  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

resource "random_password" "grafana_admin" {
  length  = 24
  special = false
}

# Prediction API keys: one for the Flink job, one for operators (curl, scripts).
resource "random_password" "api_key_flink" {
  length  = 32
  special = false
}

resource "random_password" "api_key_ops" {
  length  = 32
  special = false
}

resource "aws_key_pair" "admin" {
  key_name_prefix = "nurse-stress-"
  public_key      = var.ssh_public_key
}

resource "aws_security_group" "demo" {
  name_prefix = "nurse-stress-demo-"
  description = "Grafana public (read-only), SSH from the admin only, nothing else"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    description = "Grafana (anonymous Viewer role)"
    from_port   = 3000
    to_port     = 3000
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  ingress {
    description = "SSH from the admin (port-forward to reach Flink, Kafka UI, Prometheus)"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.admin_cidr]
  }

  egress {
    description = "Package and image downloads, git clone"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_instance" "demo" {
  ami                    = data.aws_ami.ubuntu.id
  instance_type          = var.instance_type
  key_name               = aws_key_pair.admin.key_name
  vpc_security_group_ids = [aws_security_group.demo.id]

  # "standard" caps the bill: when CPU credits run out the VM slows to its baseline
  # instead of buying surplus credits ("unlimited", the t3 default).
  credit_specification {
    cpu_credits = "standard"
  }

  metadata_options {
    http_tokens = "required" # IMDSv2 only
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.root_volume_gb
    encrypted             = true
    delete_on_termination = true
  }

  user_data = templatefile("${path.module}/cloud-init.yaml.tftpl", {
    repo_url               = var.repo_url
    repo_ref               = var.repo_ref
    grafana_admin_password = random_password.grafana_admin.result
    api_key_flink          = random_password.api_key_flink.result
    api_key_ops            = random_password.api_key_ops.result
  })
  user_data_replace_on_change = true

  tags = { Name = "nurse-stress-demo" }
}
