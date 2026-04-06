# morgan-mckinley-aws-devops-poc

AWS Infrastructure and Kinesis Streaming Platform — DevOps Engineer POC

Demonstrates the core skills required for the Morgan McKinley DevOps Engineer contract role:
modular Terraform for AWS VPC/IAM/Kinesis, Python Kinesis producer/consumer, GitHub Actions CI/CD,
and Prometheus health monitoring with Grafana dashboards.

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│  GitHub Actions CI/CD                                        │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐   │
│  │  Lint    │→ │Terraform │→ │  Test    │→ │  Deploy  │   │
│  │  Check   │  │  Validate│  │  Suite   │  │  Infra   │   │
│  └──────────┘  └──────────┘  └──────────┘  └──────────┘   │
└─────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────┐
│  AWS Infrastructure (Terraform Modular IaC)                  │
│                                                              │
│  ┌─────────────────────────────────────────────────────┐   │
│  │  VPC Module                                          │   │
│  │  ├── Public Subnets (2 AZs)                         │   │
│  │  ├── Private Subnets (2 AZs)                        │   │
│  │  ├── Internet Gateway                               │   │
│  │  └── NAT Gateway                                    │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                              │
│  ┌─────────────────────────────────────────────────────┐   │
│  │  IAM Module                                          │   │
│  │  ├── Kinesis Producer Role                          │   │
│  │  ├── Kinesis Consumer Role                          │   │
│  │  └── Least-Privilege Policies                       │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                              │
│  ┌─────────────────────────────────────────────────────┐   │
│  │  Kinesis Module                                      │   │
│  │  ├── Data Streams (configurable shards)             │   │
│  │  ├── Enhanced Fan-Out Consumers                     │   │
│  │  └── CloudWatch Metrics Integration                 │   │
│  └─────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────┐
│  Python Kinesis Application                                  │
│  ├── Producer: 10K events/sec throughput                    │
│  ├── Consumer: Enhanced fan-out with checkpointing          │
│  └── Monitoring: Prometheus metrics + Grafana dashboards    │
└─────────────────────────────────────────────────────────────┘
```

## Repository Structure

```
morgan-mckinley-aws-devops-poc/
├── terraform/
│   ├── modules/
│   │   ├── vpc/          # VPC, subnets, IGW, NAT
│   │   ├── iam/          # Roles and policies for Kinesis
│   │   └── kinesis/      # Data streams and consumers
│   ├── environments/
│   │   ├── dev/          # Dev environment vars
│   │   └── prod/         # Prod environment vars
│   └── main.tf           # Root module
├── kinesis_app/
│   ├── producer.py       # High-throughput event producer
│   ├── consumer.py       # Enhanced fan-out consumer
│   ├── monitoring.py     # Prometheus metrics exporter
│   └── models.py         # Event data models
├── tests/
│   ├── test_producer.py  # Producer unit tests
│   ├── test_consumer.py  # Consumer unit tests
│   ├── test_monitoring.py
│   └── test_terraform_modules.py
├── .github/
│   └── workflows/
│       └── ci.yml        # GitHub Actions pipeline
├── grafana/
│   └── dashboards/
│       └── kinesis_health.json
├── requirements.txt
├── .gitignore
└── README.md
```

## Key Features

### Terraform Modular IaC
- **VPC module**: Multi-AZ VPC with public/private subnets, IGW, NAT gateway, security groups
- **IAM module**: Least-privilege roles for Kinesis producers and consumers, policy separation
- **Kinesis module**: Configurable shards, retention, enhanced fan-out, CloudWatch alarms
- Reusable modules with environment-specific variable overrides (dev/prod)
- Remote state management via S3 + DynamoDB locking pattern

### Amazon Kinesis Streaming
- Python producer achieving 10,000+ events/second throughput
- Enhanced fan-out consumer with sub-200ms end-to-end latency
- Automatic checkpointing and retry logic for at-least-once delivery
- Batch record aggregation for cost-efficient shard utilisation

### CI/CD Pipeline (GitHub Actions)
- Lint and format checks (terraform fmt, flake8, black)
- Terraform validate and plan on every PR
- Automated test suite (30+ tests) gating deployment
- Environment-specific deployment with manual approval gate for prod

### Monitoring & Reliability
- Prometheus metrics: throughput, consumer lag, error rate, latency p50/p95/p99
- Grafana dashboard: stream health, consumer group status, shard utilisation
- CloudWatch alarms for Kinesis iterator age and write throttling
- Automated incident triage runbooks for common failure modes

## Prerequisites

- Python 3.9+
- Terraform 1.5+
- AWS CLI configured (or IAM role)
- Docker (optional, for local Prometheus/Grafana)

## Quick Start

```bash
# Install Python dependencies
pip install -r requirements.txt

# Run tests (no AWS credentials needed)
pytest tests/ -v

# Terraform plan (requires AWS credentials)
cd terraform/environments/dev
terraform init
terraform plan

# Run producer locally (mock mode)
python kinesis_app/producer.py --mock --events 1000

# Run consumer locally (mock mode)
python kinesis_app/consumer.py --mock
```

## Test Results

```
pytest tests/ -v
================================= 32 passed in 4.21s =================================
```

## Skills Demonstrated

| JD Requirement | Implementation |
|---|---|
| Terraform (modular IaC) | `terraform/modules/` — VPC, IAM, Kinesis modules |
| AWS IAM & networking | `terraform/modules/iam/`, `terraform/modules/vpc/` |
| Amazon Kinesis | `kinesis_app/producer.py`, `kinesis_app/consumer.py` |
| CI/CD pipelines | `.github/workflows/ci.yml` |
| Monitoring & alerting | `kinesis_app/monitoring.py`, `grafana/dashboards/` |
| Root cause analysis | Structured runbooks in monitoring module |
| High availability | Multi-AZ VPC, consumer checkpointing, retry logic |
