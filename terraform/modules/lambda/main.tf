/*
  The validator Lambda, its DLQ, and its S3 invoke permission.

  The IAM role is passed in from the iam module rather than created here. Roles
  and the things that assume them change for different reasons and get reviewed by
  different people — a security review reads terraform/modules/iam and should not
  have to also read every module that happens to create a function.
*/

resource "aws_sqs_queue" "dlq" {
  name                       = "${var.function_name}-dlq"
  message_retention_seconds  = var.dlq_retention_seconds
  sqs_managed_sse_enabled    = true
  visibility_timeout_seconds = 60

  tags = merge(var.tags, {
    Purpose   = "Batches the validator failed to process entirely — not quarantined, unprocessed."
    DataClass = "pii"
  })

  # DataClass = pii is not defensive tagging. A DLQ message contains the S3 event
  # for a batch of un-tokenized payment events, and the failure context can include
  # the record that caused the exception. It holds PII with the same sensitivity as
  # the raw bucket and must be treated that way — the retention below is a
  # compliance setting wearing an operations costume.
}

resource "aws_lambda_function" "validator" {
  function_name = var.function_name
  role          = var.role_arn
  handler       = "handler.lambda_handler"
  runtime       = "python3.12"
  architectures = ["arm64"]
  # arm64 is ~20% cheaper per GB-second than x86_64 at identical performance for
  # pure-Python work. pydantic ships arm64 wheels, so there is no build cost. There
  # is no argument for x86 here.

  filename         = var.package_path
  source_code_hash = var.package_hash

  timeout     = var.timeout_seconds
  memory_size = var.memory_mb

  reserved_concurrent_executions = var.reserved_concurrency

  dead_letter_config {
    target_arn = aws_sqs_queue.dlq.arn
  }

  environment {
    variables = {
      QUARANTINE_BUCKET = var.quarantine_bucket_name
      METRIC_NAMESPACE  = var.metric_namespace
      LOG_LEVEL         = var.log_level
      # No credentials here, ever. Environment variables are visible to anyone with
      # lambda:GetFunctionConfiguration, appear in the console, and are captured in
      # CloudTrail. Everything the function needs to authenticate comes from its
      # execution role.
    }
  }

  tracing_config {
    mode = var.enable_xray ? "Active" : "PassThrough"
  }

  tags = var.tags

  depends_on = [var.log_group_dependency]
  # The log group is created by the monitoring module with an explicit retention.
  # If the function is created first and invoked before that exists, Lambda creates
  # the group itself with "Never expire" — and Terraform then fails to create the
  # managed one because it already exists. The ordering makes the retention setting
  # actually apply.
}

resource "aws_lambda_permission" "s3_invoke" {
  statement_id  = "AllowExecutionFromS3"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.validator.function_name
  principal     = "s3.amazonaws.com"

  source_arn     = var.raw_bucket_arn
  source_account = var.account_id

  # Both source_arn and source_account. source_arn alone is nearly enough — but S3
  # bucket names are global, so if this bucket were ever deleted and the name
  # re-registered in another account, that bucket's events would match the ARN.
  # source_account closes it. This is the canonical confused-deputy scenario and it
  # costs one line to prevent.
}

resource "aws_lambda_function_event_invoke_config" "validator" {
  function_name = aws_lambda_function.validator.function_name

  maximum_retry_attempts       = 2
  maximum_event_age_in_seconds = 3600

  destination_config {
    on_failure {
      destination = aws_sqs_queue.dlq.arn
    }
  }

  # 2 retries, then the DLQ. S3 invokes Lambda asynchronously, so the retry
  # behaviour is Lambda's, not S3's — and the default (2 retries over up to 6
  # hours) means a poison batch is retried long after anyone would connect the
  # failure to the deploy that caused it. One hour is long enough to ride out a
  # transient dependency failure and short enough that the DLQ alarm fires while
  # the cause is still on someone's screen.
  #
  # Retries are safe because the handler is idempotent: it derives quarantine keys
  # deterministically from the source key, so re-processing a batch overwrites
  # rather than duplicating.
}
