terraform {
  required_version = ">= 1.5"
  required_providers {
    aws     = { source = "hashicorp/aws", version = ">= 5.40" }
    archive = { source = "hashicorp/archive", version = ">= 2.4" }
    random  = { source = "hashicorp/random", version = ">= 3.5" }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = var.project, managed_by = "terraform" }
  }
}

data "aws_caller_identity" "me" {}

locals {
  name       = var.project
  bucket     = "${var.project}-${random_id.suffix.hex}"
  data_root  = "s3://${aws_s3_bucket.lake.bucket}"
  code_root  = "s3://${aws_s3_bucket.lake.bucket}/code"
  repo_root  = abspath("${path.module}/../..")
  spark_jobs = ["clean_outages", "build_weather", "build_forecasts", "build_features", "train_model",
  "allocate_crews", "case_studies", "publish"]
  common_args = {
    "--data_root"                        = local.data_root
    "--catalog_db"                       = aws_glue_catalog_database.db.name
    "--years"                            = var.years
    "--train_end_year"                   = var.train_end_year
    "--valid_years"                      = var.valid_years
    "--test_years"                       = var.test_years
    "--extra-py-files"                   = "${local.code_root}/outage_forecast.zip"
    "--additional-python-modules"        = "pygrib>=2.1.5,shapely>=2.0,pyshp>=2.3"
    "--start_date"                       = var.start_date
    "--crews_per_division"               = tostring(var.crews_per_division)
    "--crew_cost_per_day"                = tostring(var.crew_cost_per_day)
    "--value_per_customer_hour"          = tostring(var.value_per_customer_hour)
    "--enable-glue-datacatalog"          = "true"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--job-language"                     = "python"
    "--TempDir"                          = "s3://${aws_s3_bucket.lake.bucket}/tmp/"
  }
}

resource "random_id" "suffix" {
  byte_length = 3
}

# --------------------------------------------------------------------------
# Data lake bucket: raw/ curated/ models/ reports/ code/ athena-results/
# --------------------------------------------------------------------------
resource "aws_s3_bucket" "lake" {
  bucket        = local.bucket
  force_destroy = true # lets `terraform destroy` remove everything, data included
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "expire-scratch"
    status = "Enabled"
    filter { prefix = "athena-results/" }
    expiration { days = 7 }
  }
  rule {
    id     = "expire-tmp"
    status = "Enabled"
    filter { prefix = "tmp/" }
    expiration { days = 3 }
  }
}

# --------------------------------------------------------------------------
# Code: the Python package (zip) and one entry script per job
# --------------------------------------------------------------------------
data "archive_file" "package" {
  type        = "zip"
  output_path = "${path.module}/build/outage_forecast.zip"
  dynamic "source" {
    for_each = fileset("${local.repo_root}/src/outage_forecast", "*.py")
    content {
      content  = file("${local.repo_root}/src/outage_forecast/${source.value}")
      filename = "outage_forecast/${source.value}"
    }
  }
}

resource "aws_s3_object" "package" {
  bucket = aws_s3_bucket.lake.id
  key    = "code/outage_forecast.zip"
  source = data.archive_file.package.output_path
  etag   = data.archive_file.package.output_md5
}

resource "aws_s3_object" "shell_modules" {
  for_each = toset(["config", "ingest"])
  bucket   = aws_s3_bucket.lake.id
  key      = "code/${each.key}.py"
  source   = "${local.repo_root}/src/outage_forecast/${each.key}.py"
  etag     = filemd5("${local.repo_root}/src/outage_forecast/${each.key}.py")
}

resource "aws_s3_object" "job_scripts" {
  for_each = toset(["ingest_raw", "run_step"])
  bucket   = aws_s3_bucket.lake.id
  key      = "code/jobs/${each.key}.py"
  source   = "${local.repo_root}/jobs/${each.key}.py"
  etag     = filemd5("${local.repo_root}/jobs/${each.key}.py")
}

# --------------------------------------------------------------------------
# Glue: catalog database, IAM role, jobs
# --------------------------------------------------------------------------
resource "aws_glue_catalog_database" "db" {
  name        = replace(var.project, "-", "_")
  description = "Storm outage forecasting: curated EAGLE-I, GHCN and model outputs"
}

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "${local.name}-glue"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

data "aws_iam_policy_document" "glue_data" {
  statement {
    sid       = "LakeReadWrite"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
  }
  statement {
    sid       = "ReadNoaaGhcnOpenData"
    actions   = ["s3:GetObject", "s3:ListBucket"]
    resources = ["arn:aws:s3:::noaa-ghcn-pds", "arn:aws:s3:::noaa-ghcn-pds/*"]
  }
  statement {
    sid = "CatalogWrite"
    actions = [
      "glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable",
      "glue:DeleteTable", "glue:GetPartition", "glue:GetPartitions", "glue:BatchCreatePartition",
      "glue:BatchDeletePartition", "glue:CreatePartition", "glue:UpdatePartition",
    ]
    resources = [
      "arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:catalog",
      aws_glue_catalog_database.db.arn,
      "arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:table/${aws_glue_catalog_database.db.name}/*",
      "arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:database/default",
    ]
  }
}

resource "aws_iam_role_policy" "glue_data" {
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue_data.json
}

# Job 1: download raw files (Python shell: no Spark cluster needed)
resource "aws_glue_job" "ingest_raw" {
  name     = "${local.name}-ingest_raw"
  role_arn = aws_iam_role.glue.arn
  command {
    name            = "pythonshell"
    python_version  = "3.9"
    script_location = "${local.code_root}/jobs/ingest_raw.py"
  }
  max_capacity = 1
  timeout      = 180 # minutes
  default_arguments = {
    "--data_root"      = local.data_root
    "--years"          = var.years
    "--extra-py-files" = "${local.code_root}/config.py,${local.code_root}/ingest.py"
  }
  depends_on = [aws_s3_object.job_scripts, aws_s3_object.shell_modules]
}

# Jobs 2-6: PySpark
resource "aws_glue_job" "spark" {
  for_each = toset(local.spark_jobs)

  name              = "${local.name}-${each.key}"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_workers
  timeout           = 240
  execution_property { max_concurrent_runs = 1 }
  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "${local.code_root}/jobs/run_step.py"
  }
  default_arguments = merge(local.common_args, { "--step" = each.key })
  depends_on        = [aws_s3_object.job_scripts, aws_s3_object.package]
}

# --------------------------------------------------------------------------
# Orchestration: one Step Functions run executes the whole pipeline in order
# --------------------------------------------------------------------------
data "aws_iam_policy_document" "sfn_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "sfn" {
  name               = "${local.name}-sfn"
  assume_role_policy = data.aws_iam_policy_document.sfn_assume.json
}

resource "aws_iam_role_policy" "sfn" {
  role = aws_iam_role.sfn.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"]
      Resource = concat([aws_glue_job.ingest_raw.arn], [for j in aws_glue_job.spark : j.arn])
    }]
  })
}

locals {
  pipeline_steps = concat(["ingest_raw"], local.spark_jobs)
  step_job_names = merge(
    { ingest_raw = aws_glue_job.ingest_raw.name },
    { for k, j in aws_glue_job.spark : k => j.name }
  )
  sfn_states = {
    for i, step in local.pipeline_steps : step => merge(
      {
        Type       = "Task"
        Resource   = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = { JobName = local.step_job_names[step] }
        Retry = [{
          ErrorEquals = ["Glue.ConcurrentRunsExceededException", "Glue.AWSGlueException"]
          MaxAttempts = 2, IntervalSeconds = 60, BackoffRate = 2
        }]
      },
      i == length(local.pipeline_steps) - 1 ? { End = true } : { Next = local.pipeline_steps[i + 1] }
    )
  }
}

resource "aws_sfn_state_machine" "pipeline" {
  name     = "${local.name}-pipeline"
  role_arn = aws_iam_role.sfn.arn
  definition = jsonencode({
    Comment = "Storm outage forecast: ingest -> clean -> weather -> HRRR forecasts -> features -> train -> crew allocation -> case studies -> publish"
    StartAt = local.pipeline_steps[0]
    States  = local.sfn_states
  })
}

# --------------------------------------------------------------------------
# Athena: workgroup with a per-query scan limit, plus the analysis queries
# --------------------------------------------------------------------------
resource "aws_athena_workgroup" "wg" {
  name          = local.name
  force_destroy = true
  configuration {
    enforce_workgroup_configuration    = true
    bytes_scanned_cutoff_per_query     = var.athena_scan_limit_bytes
    publish_cloudwatch_metrics_enabled = true
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
    }
  }
}

resource "aws_athena_named_query" "analysis" {
  for_each  = fileset("${local.repo_root}/sql/analysis", "*.sql")
  name      = trimsuffix(each.value, ".sql")
  workgroup = aws_athena_workgroup.wg.id
  database  = aws_glue_catalog_database.db.name
  query     = file("${local.repo_root}/sql/analysis/${each.value}")
}

# --------------------------------------------------------------------------
# Risk API: Lambda + function URL querying the predictions table
# --------------------------------------------------------------------------
data "archive_file" "api" {
  type        = "zip"
  source_file = "${local.repo_root}/api/lambda_function.py"
  output_path = "${path.module}/build/api.zip"
}

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "api" {
  name               = "${local.name}-api"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

resource "aws_iam_role_policy_attachment" "api_logs" {
  role       = aws_iam_role.api.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "api" {
  role = aws_iam_role.api.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults"]
        Resource = aws_athena_workgroup.wg.arn
      },
      {
        Effect = "Allow"
        Action = ["glue:GetDatabase", "glue:GetTable", "glue:GetPartitions", "glue:GetPartition"]
        Resource = [
          "arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:catalog",
          aws_glue_catalog_database.db.arn,
          "arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:table/${aws_glue_catalog_database.db.name}/*",
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:ListBucket", "s3:GetBucketLocation", "s3:PutObject"]
        Resource = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
      },
    ]
  })
}

resource "aws_lambda_function" "api" {
  function_name    = "${local.name}-risk-api"
  role             = aws_iam_role.api.arn
  runtime          = "python3.12"
  handler          = "lambda_function.handler"
  filename         = data.archive_file.api.output_path
  source_code_hash = data.archive_file.api.output_base64sha256
  timeout          = 30
  memory_size      = 256
  environment {
    variables = {
      GLUE_DATABASE    = aws_glue_catalog_database.db.name
      ATHENA_WORKGROUP = aws_athena_workgroup.wg.name
    }
  }
}

resource "aws_lambda_function_url" "api" {
  function_name      = aws_lambda_function.api.function_name
  authorization_type = var.public_api ? "NONE" : "AWS_IAM"
}

# A public (auth NONE) function URL also needs resource-policy grants.
resource "aws_lambda_permission" "public_url" {
  count                  = var.public_api ? 1 : 0
  statement_id           = "AllowPublicFunctionUrl"
  action                 = "lambda:InvokeFunctionUrl"
  function_name          = aws_lambda_function.api.function_name
  principal              = "*"
  function_url_auth_type = "NONE"
}

resource "aws_lambda_permission" "public_invoke" {
  count         = var.public_api ? 1 : 0
  statement_id  = "AllowPublicInvokeViaUrl"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.api.function_name
  principal     = "*"
}

# --------------------------------------------------------------------------
# Optional cost guard: email alert when monthly spend passes a limit
# --------------------------------------------------------------------------
resource "aws_budgets_budget" "guard" {
  count        = var.budget_email == "" ? 0 : 1
  name         = "${local.name}-budget"
  budget_type  = "COST"
  limit_amount = tostring(var.budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }
}
