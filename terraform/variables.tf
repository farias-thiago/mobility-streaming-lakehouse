variable "region" {
  description = "AWS region for every resource"
  type        = string
  default     = "us-east-1"
}

variable "aws_profile" {
  description = "AWS CLI profile of a personal account (never a work account)"
  type        = string
  default     = "portfolio"
}

variable "athena_scan_limit_bytes" {
  description = "Athena cancels any query that would scan more than this (Athena bills by bytes scanned)"
  type        = number
  default     = 1073741824 # 1 GiB, about half a cent
}

variable "monthly_budget_usd" {
  description = "Monthly cost budget; e-mails at 50% actual and 100% forecast"
  type        = string
  default     = "5"
}

variable "budget_email" {
  description = "Where the budget alerts go (set it in terraform.tfvars, which git ignores)"
  type        = string
}
