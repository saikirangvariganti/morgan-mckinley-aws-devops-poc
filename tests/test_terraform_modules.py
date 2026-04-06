"""Structural tests for Terraform modules — validates file presence and HCL content patterns."""
import os
import pytest

REPO_ROOT = os.path.join(os.path.dirname(__file__), "..")
TF_MODULES = os.path.join(REPO_ROOT, "terraform", "modules")


def tf_content(module: str, filename: str) -> str:
    path = os.path.join(TF_MODULES, module, filename)
    with open(path) as f:
        return f.read()


class TestVPCModule:
    def test_vpc_main_tf_exists(self):
        assert os.path.exists(os.path.join(TF_MODULES, "vpc", "main.tf"))

    def test_vpc_has_resource_aws_vpc(self):
        content = tf_content("vpc", "main.tf")
        assert "aws_vpc" in content

    def test_vpc_has_internet_gateway(self):
        content = tf_content("vpc", "main.tf")
        assert "aws_internet_gateway" in content

    def test_vpc_has_nat_gateway(self):
        content = tf_content("vpc", "main.tf")
        assert "aws_nat_gateway" in content

    def test_vpc_has_public_subnets(self):
        content = tf_content("vpc", "main.tf")
        assert "public" in content

    def test_vpc_has_private_subnets(self):
        content = tf_content("vpc", "main.tf")
        assert "private" in content

    def test_vpc_has_outputs(self):
        content = tf_content("vpc", "main.tf")
        assert "output" in content


class TestIAMModule:
    def test_iam_main_tf_exists(self):
        assert os.path.exists(os.path.join(TF_MODULES, "iam", "main.tf"))

    def test_iam_has_producer_role(self):
        content = tf_content("iam", "main.tf")
        assert "kinesis_producer" in content

    def test_iam_has_consumer_role(self):
        content = tf_content("iam", "main.tf")
        assert "kinesis_consumer" in content

    def test_iam_has_least_privilege_actions(self):
        content = tf_content("iam", "main.tf")
        assert "PutRecord" in content
        assert "GetRecords" in content

    def test_iam_has_role_policy_attachment(self):
        content = tf_content("iam", "main.tf")
        assert "aws_iam_role_policy_attachment" in content


class TestKinesisModule:
    def test_kinesis_main_tf_exists(self):
        assert os.path.exists(os.path.join(TF_MODULES, "kinesis", "main.tf"))

    def test_kinesis_has_stream_resource(self):
        content = tf_content("kinesis", "main.tf")
        assert "aws_kinesis_stream" in content

    def test_kinesis_has_shard_count(self):
        content = tf_content("kinesis", "main.tf")
        assert "shard_count" in content

    def test_kinesis_has_cloudwatch_alarms(self):
        content = tf_content("kinesis", "main.tf")
        assert "aws_cloudwatch_metric_alarm" in content

    def test_kinesis_has_consumer(self):
        content = tf_content("kinesis", "main.tf")
        assert "aws_kinesis_stream_consumer" in content

    def test_kinesis_has_outputs(self):
        content = tf_content("kinesis", "main.tf")
        assert "stream_arn" in content
