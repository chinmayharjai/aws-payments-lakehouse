/*
  Per-user transaction velocity counters.

  DynamoDB rather than RDS for this one access pattern, and the justification is
  in the README's "RDS vs DynamoDB" section. The short version: this table answers
  exactly one question — "how many transactions has this VPA made in the last 10
  minutes?" — at single-digit-millisecond latency, keyed by a value known at call
  time, with rows that expire on their own. That is the shape DynamoDB is for.

  The moment the question becomes "which cities saw unusual velocity yesterday",
  it belongs in Postgres, and forcing it into DynamoDB means a full table scan
  that costs more than the query is worth.
*/

resource "aws_dynamodb_table" "velocity" {
  name = "${var.name_prefix}-velocity-counters"

  billing_mode = var.billing_mode
  # PAY_PER_REQUEST by default. UPI traffic has a ~4x swing between the 04:00
  # trough and the 20:00 peak (see the daily curve in the simulator). Provisioned
  # capacity means either paying for peak all day or being throttled at peak, and
  # autoscaling reacts in minutes to a spike that lasts seconds. On-demand costs
  # more per request and less per month for this shape.

  read_capacity  = var.billing_mode == "PROVISIONED" ? var.read_capacity : null
  write_capacity = var.billing_mode == "PROVISIONED" ? var.write_capacity : null

  hash_key  = "payer_token"
  range_key = "window_start"

  attribute {
    name = "payer_token"
    type = "S"
  }

  attribute {
    name = "window_start"
    type = "S"
  }

  /*
    The key design, which is the whole table.

    hash_key = payer_token — the HASHED VPA, never the raw one. This table is
    written by the silver layer, downstream of tokenization, and putting a raw VPA
    in a partition key would put PII in every CloudWatch metric dimension, every
    throttling error message, and every DynamoDB Streams record. Tokenizing in
    Spark and then leaking the identifier through the key would be a lot of work
    for nothing.

    range_key = window_start — the 10-minute bucket as an ISO string. This makes
    "the last 10 minutes for this user" a Query on one partition with a range
    condition, which is the cheapest read DynamoDB offers: no scan, no index, no
    filter. A schema of one item per user with a list of timestamps would need a
    read-modify-write per transaction and would hit the 400KB item limit for a
    busy merchant.

    The partition key is a user token, so writes spread evenly across partitions by
    construction. A key like `city` or `merchant_category` would concentrate every
    Mumbai transaction on one partition — the classic hot-partition failure, which
    throttles at exactly the moment traffic peaks.
  */

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  /*
    TTL is what makes this table's storage bounded, and it is free — DynamoDB does
    not charge for TTL deletes, unlike a DeleteItem which costs a write unit.

    5M transactions/day into 10-minute windows would otherwise grow forever. The
    velocity signal is worthless after an hour; keeping it for a year is paying to
    store an answer nobody will ask for.

    The caveat that matters: TTL deletion is asynchronous and AWS makes no latency
    guarantee — typically minutes, occasionally 48 hours. Any reader must therefore
    filter on expires_at itself rather than trusting the item's absence. Code that
    assumes TTL is prompt works in dev and returns stale velocity counts in prod at
    exactly the wrong moment. serving/dynamodb_velocity_writer.py filters
    explicitly for this reason.
  */

  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_key_arn
    # A customer-managed key rather than the AWS-owned default. The default is free
    # but invisible: you cannot audit its use, cannot revoke it, and it does not
    # appear in CloudTrail. For a table keyed by a payment identifier — even a
    # hashed one — the ability to prove who decrypted what is the point.
  }

  point_in_time_recovery {
    enabled = var.point_in_time_recovery
  }

  deletion_protection_enabled = var.deletion_protection

  tags = merge(var.tags, {
    DataClass = "tokenized"
    Purpose   = "10-minute velocity counters per payer token. TTL-expired."
  })
}

resource "aws_appautoscaling_target" "read" {
  count = var.billing_mode == "PROVISIONED" ? 1 : 0

  max_capacity       = var.read_capacity * 10
  min_capacity       = var.read_capacity
  resource_id        = "table/${aws_dynamodb_table.velocity.name}"
  scalable_dimension = "dynamodb:table:ReadCapacityUnits"
  service_namespace  = "dynamodb"
}

resource "aws_appautoscaling_policy" "read" {
  count = var.billing_mode == "PROVISIONED" ? 1 : 0

  name               = "${var.name_prefix}-velocity-read-scaling"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.read[0].resource_id
  scalable_dimension = aws_appautoscaling_target.read[0].scalable_dimension
  service_namespace  = aws_appautoscaling_target.read[0].service_namespace

  target_tracking_scaling_policy_configuration {
    target_value = 70
    predefined_metric_specification {
      predefined_metric_type = "DynamoDBReadCapacityUtilization"
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "throttled_writes" {
  count = var.alerts_topic_arn == null ? 0 : 1

  alarm_name        = "${var.name_prefix}-velocity-write-throttles"
  alarm_description = "Velocity counter writes throttled. Velocity data is being lost, so fraud signals are silently degraded — the pipeline does not fail, it just stops seeing things."

  namespace   = "AWS/DynamoDB"
  metric_name = "ThrottledRequests"
  statistic   = "Sum"
  dimensions  = { TableName = aws_dynamodb_table.velocity.name }

  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  period              = 300
  evaluation_periods  = 1

  alarm_actions      = [var.alerts_topic_arn]
  treat_missing_data = "notBreaching"

  tags = var.tags
}
