variable "stream_name"      { default = "platform-events" }
variable "shard_count"      { default = 2 }
variable "retention_hours"  { default = 24 }
variable "project"          { default = "morgan-mckinley-poc" }
variable "environment"      { default = "dev" }
variable "consumer_name"    { default = "analytics-consumer" }

resource "aws_kinesis_stream" "platform_events" {
  name             = "${var.stream_name}-${var.environment}"
  shard_count      = var.shard_count
  retention_period = var.retention_hours

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  tags = {
    Name    = "${var.stream_name}-${var.environment}"
    Project = var.project
    Env     = var.environment
  }
}

resource "aws_kinesis_stream_consumer" "analytics" {
  name       = var.consumer_name
  stream_arn = aws_kinesis_stream.platform_events.arn
}

resource "aws_cloudwatch_metric_alarm" "iterator_age_high" {
  alarm_name          = "${var.stream_name}-${var.environment}-iterator-age-high"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "GetRecords.IteratorAgeMilliseconds"
  namespace           = "AWS/Kinesis"
  period              = 60
  statistic           = "Maximum"
  threshold           = 60000  # 1 minute lag threshold
  alarm_description   = "Kinesis consumer lag exceeds 1 minute"
  dimensions          = { StreamName = aws_kinesis_stream.platform_events.name }
}

resource "aws_cloudwatch_metric_alarm" "write_throttle" {
  alarm_name          = "${var.stream_name}-${var.environment}-write-throttle"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "WriteProvisionedThroughputExceeded"
  namespace           = "AWS/Kinesis"
  period              = 60
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Kinesis write throttling detected"
  dimensions          = { StreamName = aws_kinesis_stream.platform_events.name }
}

output "stream_arn"  { value = aws_kinesis_stream.platform_events.arn }
output "stream_name" { value = aws_kinesis_stream.platform_events.name }
