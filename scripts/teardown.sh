#!/usr/bin/env bash
# Delete every AWS resource this project created, including the S3 data.
set -euo pipefail
cd "$(dirname "$0")/../infra/terraform"
terraform destroy "$@"
