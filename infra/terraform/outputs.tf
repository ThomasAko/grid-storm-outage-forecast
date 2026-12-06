output "bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "glue_database" {
  value = aws_glue_catalog_database.db.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.wg.name
}

output "state_machine_arn" {
  value = aws_sfn_state_machine.pipeline.arn
}

output "risk_api_url" {
  value = aws_lambda_function_url.api.function_url
}

output "run_pipeline" {
  value = "aws stepfunctions start-execution --state-machine-arn ${aws_sfn_state_machine.pipeline.arn}"
}
