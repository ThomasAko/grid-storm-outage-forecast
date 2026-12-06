#!/usr/bin/env bash
# Create (or update) all AWS resources. Needs: terraform >= 1.5, AWS credentials.
#   scripts/deploy.sh                       # defaults (us-east-1, 2015-2024)
#   scripts/deploy.sh -var budget_email=you@example.com
set -euo pipefail
cd "$(dirname "$0")/../infra/terraform"
terraform init -upgrade
terraform apply "$@"
echo
echo "Start the pipeline (about 1-2 hours end to end):"
echo "  $(terraform output -raw run_pipeline)"
