provider "aws" {
  region = var.aws_region
}

variable "aws_region" {
  default = "us-east-1"
}

variable "project_name" {
  default = "nyc-311"
}

resource "aws_s3_bucket" "bronze" {
  bucket = "${var.project_name}-bronze-${var.project_name}"

  tags = {
    Project = var.project_name
    Layer   = "bronze"
  }
}

resource "aws_s3_bucket" "silver" {
  bucket = "${var.project_name}-silver-${var.project_name}"

  tags = {
    Project = var.project_name
    Layer   = "silver"
  }
}

resource "aws_s3_bucket_versioning" "bronze" {
  bucket = aws_s3_bucket.bronze.id
  versioning_configuration {
    status = "Enabled"
  }
}

output "bronze_bucket_name" {
  value = aws_s3_bucket.bronze.bucket
}

output "silver_bucket_name" {
  value = aws_s3_bucket.silver.bucket
}