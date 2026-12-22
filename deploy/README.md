# Deploy: one VM with a public, read-only Grafana

`deploy/terraform/` creates one EC2 instance that runs the same `docker compose` stack as
a laptop, with `deploy/docker-compose.public.yml` on top. Anyone with the URL can view the
Grafana dashboards. Nothing else is reachable from the internet: Flink, Kafka UI,
Prometheus and the API are only reachable through an SSH tunnel from your IP.

**Nothing in this directory has been applied.** `terraform validate` and `terraform fmt
-check` run in CI. The VM itself has not been created, so the boot time below is an
estimate, not a measurement.

## Why one VM

| Option | Why not (for a demo) |
|---|---|
| ECS/EKS + MSK + Managed Flink | Several managed services with their own minimum costs, for a stack that fits on one machine at the loads in `docs/benchmarks.md`. That is the production shape, not the demo. |
| Free-tier t3.micro | 1 GiB of RAM. The stack uses about 2.1 GB at idle (`docker stats`, local run, 2026-12-22). |
| t3.large (8 GiB, $0.0832/h) | Fits in memory, but the benchmarks ran on 4 CPUs. With 2 vCPUs, Kafka, Flink and the producer would compete at replay load. |
| **t3.xlarge (4 vCPU, 16 GiB)** | The same CPU count as the benchmark machine. `cpu_credits = "standard"` caps the bill: if the burst credits run out, the VM slows down instead of buying more. |

## Cost

AWS Price List, us-east-1, on-demand, fetched 2026-12-22 (EC2 offer version
20261222000154; VPC offer published 2026-12-14), at 730 hours a month:

| Item | Price | Per month |
|---|---|---|
| t3.xlarge, Linux | $0.1664 per hour | $121.47 |
| 50 GB gp3 root volume | $0.08 per GB-month | $4.00 |
| Public IPv4 address | $0.005 per hour | $3.65 |
| **Total** | | **$129.12** |

Not included:

- **Data transfer out** to Grafana viewers. This is small for dashboards, but it is
  charged per GB.
- **Taxes.**
- **CPU credits.** These cost nothing extra in `standard` mode.

Stopping the instance when no one is looking (`aws ec2 stop-instances`) stops the instance
charge. The volume and the IPv4 address are still billed while it is stopped.

Prices come from `https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonEC2/current/us-east-1/index.csv`
and `.../AmazonVPC/current/us-east-1/index.csv`. Check them again before you apply.

## Run it

You need an AWS account, credentials in your shell (`aws sts get-caller-identity` works)
and Terraform 1.6 or newer.

```bash
cd deploy/terraform
terraform init
terraform plan -out demo.tfplan \
  -var "admin_cidr=$(curl -s https://checkip.amazonaws.com)/32" \
  -var "ssh_public_key=$(cat ~/.ssh/id_ed25519.pub)"
terraform apply demo.tfplan
terraform output grafana_url
```

The plan should create exactly 4 resources: a key pair, a security group, the instance
and a random password. If it shows more, stop and read the plan.

The VM installs Docker, clones the repo and builds the images on first boot. Estimate
10–15 minutes; this has not been timed. To watch it:

```bash
ssh ubuntu@$(terraform output -raw grafana_url | cut -d/ -f3 | cut -d: -f1) tail -f /var/log/cloud-init-output.log
```

The admin login for Grafana is `admin` with `terraform output -raw grafana_admin_password`.

## Tear it down

```bash
terraform destroy \
  -var "admin_cidr=0.0.0.1/32" \
  -var "ssh_public_key=unused"
```

## Before this is anything more than a demo

- Put TLS in front of Grafana (a load balancer with an ACM certificate, or Caddy on the VM).
- Keep Terraform state in a remote backend (S3 with locking), not on your laptop.
- Replace the replay producer with the site's real device feed (`docs/onboarding-a-new-site.md`).
- The data stays on one disk with no backups. A real deployment needs snapshots or
  managed storage.
