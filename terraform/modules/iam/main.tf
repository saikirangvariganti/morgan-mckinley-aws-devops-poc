variable "project"     { default = "morgan-mckinley-poc" }
variable "environment" { default = "dev" }
variable "stream_arn"  { default = "*" }

data "aws_iam_policy_document" "kinesis_producer_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals { type = "Service"; identifiers = ["ec2.amazonaws.com"] }
  }
}

resource "aws_iam_role" "kinesis_producer" {
  name               = "${var.project}-${var.environment}-kinesis-producer"
  assume_role_policy = data.aws_iam_policy_document.kinesis_producer_assume.json
  tags               = { Project = var.project, Env = var.environment }
}

resource "aws_iam_policy" "kinesis_producer_policy" {
  name = "${var.project}-${var.environment}-kinesis-producer-policy"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["kinesis:PutRecord", "kinesis:PutRecords", "kinesis:DescribeStream", "kinesis:DescribeStreamSummary"]
      Resource = [var.stream_arn]
    }]
  })
}

resource "aws_iam_role_policy_attachment" "producer_attach" {
  role       = aws_iam_role.kinesis_producer.name
  policy_arn = aws_iam_policy.kinesis_producer_policy.arn
}

data "aws_iam_policy_document" "kinesis_consumer_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals { type = "Service"; identifiers = ["ec2.amazonaws.com", "lambda.amazonaws.com"] }
  }
}

resource "aws_iam_role" "kinesis_consumer" {
  name               = "${var.project}-${var.environment}-kinesis-consumer"
  assume_role_policy = data.aws_iam_policy_document.kinesis_consumer_assume.json
  tags               = { Project = var.project, Env = var.environment }
}

resource "aws_iam_policy" "kinesis_consumer_policy" {
  name = "${var.project}-${var.environment}-kinesis-consumer-policy"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "kinesis:GetShardIterator", "kinesis:GetRecords", "kinesis:DescribeStream",
        "kinesis:DescribeStreamSummary", "kinesis:ListShards", "kinesis:ListStreams",
        "kinesis:SubscribeToShard", "kinesis:RegisterStreamConsumer",
        "kinesis:DeregisterStreamConsumer", "kinesis:DescribeStreamConsumer"
      ]
      Resource = [var.stream_arn, "${var.stream_arn}/*"]
    }]
  })
}

resource "aws_iam_role_policy_attachment" "consumer_attach" {
  role       = aws_iam_role.kinesis_consumer.name
  policy_arn = aws_iam_policy.kinesis_consumer_policy.arn
}

output "producer_role_arn" { value = aws_iam_role.kinesis_producer.arn }
output "consumer_role_arn" { value = aws_iam_role.kinesis_consumer.arn }
