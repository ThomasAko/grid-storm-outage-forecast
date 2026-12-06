#!/usr/bin/env bash
# Start the Step Functions pipeline and wait for it to finish.
set -euo pipefail
cd "$(dirname "$0")/../infra/terraform"
ARN=$(terraform output -raw state_machine_arn)
EXEC=$(aws stepfunctions start-execution --state-machine-arn "$ARN" --query executionArn --output text)
echo "started $EXEC"
while true; do
  STATUS=$(aws stepfunctions describe-execution --execution-arn "$EXEC" --query status --output text)
  echo "$(date +%H:%M:%S) $STATUS"
  [[ "$STATUS" != "RUNNING" ]] && break
  sleep 60
done
BUCKET=$(terraform output -raw bucket)
aws s3 cp "s3://$BUCKET/reports/summary.json" ../../reports/summary.json && \
  python ../../scripts/make_results_md.py ../../reports/summary.json > ../../reports/RESULTS.md && \
  echo "results written to reports/RESULTS.md"
