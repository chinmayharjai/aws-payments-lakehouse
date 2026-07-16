/*
  Monitoring: billing alarm first, then the operational alarms.

  The billing alarm is the first resource in this module and the first thing the
  root module instantiates, deliberately. It is the only alarm that protects you
  from the platform itself. Every other alarm here tells you the pipeline is
  broken; this one tells you the pipeline is working far too hard, which is the
  failure that arrives as an invoice three weeks later rather than as a page.

  A recursive Lambda (an S3 write triggering the Lambda that writes to S3) can
  bill four figures overnight and looks like nothing at all on a dashboard.
*/

# Billing metrics are ONLY published to us-east-1, regardless of where the rest
# of the stack lives. This is an AWS quirk that silently produces an alarm stuck
# in INSUFFICIENT_DATA forever — it looks configured, it is decoration. The
# provider alias is passed in from the root module for exactly this reason.
resource "aws_cloudwatch_metric_alarm" "billing" {
  for_each = toset([for t in var.billing_alarm_thresholds_usd : tostring(t)])
  provider = aws.us_east_1

  alarm_name        = "${var.name_prefix}-billing-over-${each.value}-usd"
  alarm_description = "Estimated AWS charges exceeded $${each.value}. Check the Cost Explorer breakdown before assuming it is the pipeline."
  namespace         = "AWS/Billing"
  metric_name       = "EstimatedCharges"
  statistic         = "Maximum"
  dimensions        = { Currency = "USD" }

  comparison_operator = "GreaterThanThreshold"
  threshold           = tonumber(each.value)
  # 6h period: billing metrics only update every few hours, so a 5-minute period
  # would spend most of its life in INSUFFICIENT_DATA and train you to ignore it.
  period             = 21600
  evaluation_periods = 1

  # Multiple thresholds rather than one. A single alarm at the budget ceiling
  # fires when it is already too late; a ladder (10/25/50) tells you the shape of
  # the problem while there is still time to turn something off.
  alarm_actions             = [aws_sns_topic.alerts.arn]
  ok_actions                = [aws_sns_topic.alerts.arn]
  treat_missing_data        = "notBreaching"
  insufficient_data_actions = []

  tags = var.tags
}

resource "aws_sns_topic" "alerts" {
  name              = "${var.name_prefix}-alerts"
  kms_master_key_id = "alias/aws/sns"
  tags              = var.tags
}

resource "aws_sns_topic_subscription" "email" {
  count = var.alert_email == "" ? 0 : 1

  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
  # Email requires the recipient to click a confirmation link. Terraform reports
  # this subscription as created while it sits in "PendingConfirmation" and
  # delivers nothing — so `terraform apply` succeeding is NOT evidence that alerts
  # work. Confirm the subscription, then trigger a test alarm.
}

# --- Operational alarms -----------------------------------------------------

resource "aws_cloudwatch_metric_alarm" "quarantine_rate" {
  alarm_name        = "${var.name_prefix}-quarantine-rate-high"
  alarm_description = "Quarantine rate above ${var.quarantine_rate_threshold_pct}%. Baseline is ~1.97% (see data/_manifest.json). Runbook: runbooks/quarantine_spike.md"

  namespace   = var.metric_namespace
  metric_name = "QuarantineRate"
  statistic   = "Average"

  comparison_operator = "GreaterThanThreshold"
  threshold           = var.quarantine_rate_threshold_pct
  period              = 300
  # 3 consecutive periods, not 1. The quarantine rate is a ratio, and a batch of
  # 40 events with 3 bad ones is 7.5% — a meaningless spike from a small
  # denominator. Requiring 15 sustained minutes filters the arithmetic noise and
  # keeps the alarm about the upstream actually changing.
  evaluation_periods  = 3
  datapoints_to_alarm = 3

  alarm_actions      = [aws_sns_topic.alerts.arn]
  ok_actions         = [aws_sns_topic.alerts.arn]
  treat_missing_data = "notBreaching"

  tags = var.tags
}

resource "aws_cloudwatch_metric_alarm" "quarantine_rate_zero" {
  alarm_name        = "${var.name_prefix}-quarantine-rate-suspiciously-zero"
  alarm_description = "Quarantine rate has been 0% for an hour. The upstream does not produce clean data; this means the validator stopped validating, not that the data got better."

  namespace   = var.metric_namespace
  metric_name = "QuarantineRate"
  statistic   = "Maximum"

  comparison_operator = "LessThanOrEqualToThreshold"
  threshold           = 0
  period              = 900
  evaluation_periods  = 4

  # The alarm nobody writes. A validator that silently stops rejecting looks
  # identical to a clean upstream on every dashboard — the graph is flat and green
  # and the pipeline is broken. Given a known ~2% baseline, zero is a stronger
  # signal of failure than a spike is.
  alarm_actions      = [aws_sns_topic.alerts.arn]
  treat_missing_data = "breaching"

  tags = var.tags
}

resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  alarm_name        = "${var.name_prefix}-validator-errors"
  alarm_description = "Validator Lambda erroring. Runbook: runbooks/lambda_failure_recovery.md"

  namespace   = "AWS/Lambda"
  metric_name = "Errors"
  statistic   = "Sum"
  dimensions  = { FunctionName = var.validator_function_name }

  comparison_operator = "GreaterThanThreshold"
  threshold           = var.lambda_error_threshold
  period              = 300
  evaluation_periods  = 1

  alarm_actions      = [aws_sns_topic.alerts.arn]
  treat_missing_data = "notBreaching"

  tags = var.tags
}

resource "aws_cloudwatch_metric_alarm" "lambda_throttles" {
  alarm_name        = "${var.name_prefix}-validator-throttled"
  alarm_description = "Validator Lambda throttled — events are backing up in S3 and the pipeline is falling behind."

  namespace   = "AWS/Lambda"
  metric_name = "Throttles"
  statistic   = "Sum"
  dimensions  = { FunctionName = var.validator_function_name }

  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  period              = 300
  evaluation_periods  = 1

  alarm_actions      = [aws_sns_topic.alerts.arn]
  treat_missing_data = "notBreaching"

  tags = var.tags
}

resource "aws_cloudwatch_metric_alarm" "dlq_not_empty" {
  alarm_name        = "${var.name_prefix}-validator-dlq-not-empty"
  alarm_description = "Batches in the validator DLQ. These are events that failed processing entirely — not quarantined, lost."

  namespace   = "AWS/SQS"
  metric_name = "ApproximateNumberOfMessagesVisible"
  statistic   = "Maximum"
  dimensions  = { QueueName = var.dlq_name }

  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  period              = 300
  evaluation_periods  = 1

  # Any message here is worth waking someone. A quarantined event is handled — it
  # is in a bucket with a reason tag. A DLQ'd batch was never processed at all,
  # and if the DLQ retention expires before anyone looks, the events are gone with
  # no record they existed.
  alarm_actions      = [aws_sns_topic.alerts.arn]
  treat_missing_data = "notBreaching"

  tags = var.tags
}

# --- Log retention ----------------------------------------------------------

resource "aws_cloudwatch_log_group" "validator" {
  name              = "/aws/lambda/${var.validator_function_name}"
  retention_in_days = var.log_retention_days
  kms_key_id        = var.logs_kms_key_arn

  # Created explicitly rather than letting Lambda create it on first invocation.
  # The implicit one defaults to "Never expire", which is both a slowly growing
  # bill and, for logs that contain VPA fragments in error messages, a compliance
  # problem that nobody chose.
  tags = var.tags
}

resource "aws_cloudwatch_dashboard" "pipeline" {
  dashboard_name = "${var.name_prefix}-pipeline"

  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric"
        width  = 12
        height = 6
        properties = {
          title  = "Validation outcome (baseline ~1.97% quarantine)"
          region = var.region
          metrics = [
            [var.metric_namespace, "ValidCount", { stat = "Sum", label = "valid" }],
            [".", "QuarantineCount", { stat = "Sum", label = "quarantined" }],
          ]
          period = 300
          view   = "timeSeries"
        }
      },
      {
        type   = "metric"
        width  = 12
        height = 6
        properties = {
          title   = "Quarantine rate %"
          region  = var.region
          metrics = [[var.metric_namespace, "QuarantineRate", { stat = "Average" }]]
          period  = 300
          view    = "timeSeries"
          annotations = {
            horizontal = [
              { label = "alarm", value = var.quarantine_rate_threshold_pct },
              { label = "baseline", value = 1.97 },
            ]
          }
          yAxis = { left = { min = 0 } }
        }
      },
      {
        type   = "metric"
        width  = 24
        height = 6
        properties = {
          title  = "Validator Lambda health"
          region = var.region
          metrics = [
            ["AWS/Lambda", "Invocations", "FunctionName", var.validator_function_name, { stat = "Sum" }],
            [".", "Errors", ".", ".", { stat = "Sum" }],
            [".", "Throttles", ".", ".", { stat = "Sum" }],
            [".", "Duration", ".", ".", { stat = "p99" }],
          ]
          period = 300
          view   = "timeSeries"
        }
      },
    ]
  })
}
