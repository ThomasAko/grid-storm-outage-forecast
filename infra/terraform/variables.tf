variable "project" {
  description = "Name prefix for every resource"
  type        = string
  default     = "storm-outage-forecast"
}

variable "region" {
  description = "us-east-1 is where the NOAA GHCN open-data bucket lives (no cross-region transfer)"
  type        = string
  default     = "us-east-1"
}

variable "years" {
  description = "Years to process; HRRR day-ahead forecasts exist from July 2018"
  type        = string
  default     = "2018-2024"
}

variable "start_date" {
  type    = string
  default = "2018-08-01"
}

# Crew allocation - ILLUSTRATIVE defaults; replace with the client's numbers.
variable "crews_per_division" {
  type    = number
  default = 100
}

variable "crew_cost_per_day" {
  type    = number
  default = 15000
}

variable "value_per_customer_hour" {
  type    = number
  default = 10
}

variable "train_end_year" {
  type    = string
  default = "2021"
}

variable "valid_years" {
  type    = string
  default = "2022"
}

variable "test_years" {
  type    = string
  default = "2023,2024"
}

variable "glue_worker_type" {
  description = "G.1X = 4 vCPU / 16 GB per worker"
  type        = string
  default     = "G.1X"
}

variable "glue_workers" {
  description = "Workers per Spark job (minimum 2)"
  type        = number
  default     = 10
}

variable "athena_scan_limit_bytes" {
  description = "Athena refuses any single query that would scan more than this"
  type        = number
  default     = 10737418240 # 10 GB
}

variable "public_api" {
  description = "true = anyone with the URL can call the risk API; false = signed (IAM) requests only"
  type        = bool
  default     = false
}

variable "budget_email" {
  description = "If set, create a monthly AWS budget alert to this address"
  type        = string
  default     = ""
}

variable "budget_usd" {
  type    = number
  default = 50
}
