provider "aws" {
  region = "us-east-1"
}

# ---------------------------------------------------------
# 1. ElastiCache for Redis (Online Store)
# ---------------------------------------------------------
resource "aws_elasticache_cluster" "feast_redis" {
  cluster_id           = "feast-online-store"
  engine               = "redis"
  node_type            = "cache.t3.micro"
  num_cache_nodes      = 1
  parameter_group_name = "default.redis7"
  engine_version       = "7.0"
  port                 = 6379
}

# ---------------------------------------------------------
# 2. Redshift Serverless (Offline Store)
# ---------------------------------------------------------
resource "aws_redshiftserverless_namespace" "feast_offline" {
  namespace_name      = "feast-offline-store"
  admin_username      = "admin"
  admin_user_password = "ReplaceWithSecurePassword123!"
}

resource "aws_redshiftserverless_workgroup" "feast_offline_wg" {
  namespace_name = aws_redshiftserverless_namespace.feast_offline.namespace_name
  workgroup_name = "feast-offline-workgroup"
  base_capacity  = 8
}

# ---------------------------------------------------------
# 3. AWS Glue (PySpark Compute)
# ---------------------------------------------------------
resource "aws_glue_job" "feature_engineering" {
  name     = "txn_feature_engineering"
  role_arn = aws_iam_role.glue_role.arn

  command {
    script_location = "s3://${aws_s3_bucket.artifacts.id}/scripts/feature_engineering.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language" = "python"
    "--input"        = "s3://${aws_s3_bucket.data.id}/raw/transactions.csv"
    "--output"       = "s3://${aws_s3_bucket.data.id}/features/features.parquet"
  }

  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 10
}

# (Note: IAM Roles and S3 buckets omitted for brevity. You will need to 
# configure aws_iam_role.glue_role and aws_s3_bucket resources to match your environment.)
