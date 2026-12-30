#!/usr/bin/env python3
# Copyright 2023 Greptime Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Offline regression coverage for CI runner selection and lifecycle."""

import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

SCRIPTS = Path(__file__).parents[2] / ".github/scripts"
sys.path.insert(0, str(SCRIPTS))


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


config = load("ci_config_test", "ci-runner-config.py")
aws = load("aws_provision_test", "aws-ec2-runner-provision.py")
teardown = load("aws_teardown_test", "aws-ec2-runner-teardown.py")


def provision_config(**overrides):
    return aws.ProvisionConfig(**({
        "region": "ap-southeast-1", "image_id": "ami-test", "instance_type": "c7i.2xlarge",
        "subnet_id": "subnet-test", "security_group_id": "sg-test", "repo": "owner/repo",
        "run_id": "123-2", "github_token": "secret", "system_disk_gib": 80,
    } | overrides))


def client_with_image(size=40, arch="x86_64"):
    client = Mock()
    client.describe_images.return_value = {"Images": [{
        "State": "available", "Architecture": arch, "RootDeviceName": "/dev/sda1",
        "BlockDeviceMappings": [{"DeviceName": "/dev/sda1", "Ebs": {"VolumeSize": size}}],
    }]}
    client.describe_instance_types.return_value = {"InstanceTypes": [{
        "ProcessorInfo": {"SupportedArchitectures": ["x86_64"]},
    }]}
    client.run_instances.return_value = {"Instances": [{"InstanceId": "i-test"}]}
    client.get_console_output.return_value = {"Output": "boot log"}
    return client


class ProviderConfigTest(unittest.TestCase):
    def test_defaults_and_overrides(self):
        for provider, requested, expected in (
            ("Aliyun", "auto", "ecs.c9i.2xlarge"), ("AWS", "auto", "c7i.2xlarge"),
            ("Aliyun", "ecs.c9i.4xlarge", "ecs.c9i.4xlarge"),
            ("AWS", "c6i.4xlarge", "c6i.4xlarge"),
            ("AWS", "c7i.metal-24xl", "c7i.metal-24xl"),
        ):
            with self.subTest(provider=provider, requested=requested):
                self.assertEqual(config.resolve_instance_type(provider, requested), expected)

    def test_traces_workflow_runner_defaults_and_overrides(self):
        workflow = (SCRIPTS.parent / "workflows/tracesbench.yml").read_text()
        step = workflow.split("    - name: Resolve CI runner\n", 1)[1].split("    - name:", 1)[0]
        command = textwrap.dedent(step.split("      run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "greptimedb").symlink_to(SCRIPTS.parents[1], target_is_directory=True)
            output = root / "output"
            for provider, requested, expected in (
                ("Aliyun", "auto", "ecs.g9i.2xlarge"),
                ("AWS", "auto", "m7i.2xlarge"),
                ("Aliyun", "ecs.c9i.4xlarge", "ecs.c9i.4xlarge"),
                ("AWS", "c7i.4xlarge", "c7i.4xlarge"),
                ("invalid", "auto", None),
                ("AWS", "ecs.g9i.2xlarge", None),
            ):
                with self.subTest(provider=provider, requested=requested):
                    output.write_text("")
                    result = subprocess.run(
                        ["bash", "-c", command], cwd=root, capture_output=True, text=True,
                        env=dict(os.environ, PROVIDER=provider, REQUESTED_INSTANCE_TYPE=requested,
                                 GITHUB_OUTPUT=str(output)), timeout=10,
                    )
                    if expected is None:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertEqual(output.read_text(), "")
                    else:
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(output.read_text(), f"instance_type={expected}\n")
        self.assertRegex(workflow, r"(?s)db_cpus:.*?default: '8'")
        self.assertRegex(workflow, r"(?s)db_memory:.*?default: 32g")

    def test_traces_selected_targets_and_image_tag(self):
        workflow = (SCRIPTS.parent / "workflows/tracesbench.yml").read_text()
        step = workflow.split("    - name: Validate selected targets\n", 1)[1].split("    - name:", 1)[0]
        command = textwrap.dedent(step.split("      run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            for enabled, tag, expected in (
                (("true", "false", "false"), "latest", "greptimedb"),
                (("false", "true", "false"), "", "victoriatraces"),
                (("false", "false", "true"), "", "tempo"),
                (("true", "true", "true"), "v1.3.0-beta.1", "greptimedb,victoriatraces,tempo"),
                (("false", "false", "false"), "latest", None),
                (("true", "false", "false"), "latest; touch /tmp/unexpected", None),
                (("true", "false", "false"), "", None),
                (("invalid", "false", "false"), "latest", None),
            ):
                with self.subTest(enabled=enabled, tag=tag):
                    output.write_text("")
                    env = dict(os.environ, GREPTIMEDB_TAG=tag, GITHUB_OUTPUT=str(output), INCLUDE_TEMPO_T06="false")
                    env.update(zip(("greptimedb", "victoriatraces", "tempo"), enabled))
                    result = subprocess.run(["bash", "-c", command], env=env,
                                            capture_output=True, text=True, timeout=5)
                    if expected is None:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertNotIn("targets=", output.read_text())
                    else:
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertIn(f"targets={expected}\n", output.read_text())

    def test_wrong_provider_and_shell_fragments_rejected(self):
        for provider, requested in (("ec2", "auto"), ("AWS", "ecs.c9i.2xlarge"),
                                    ("Aliyun", "c7i.2xlarge"), ("AWS", ""),
                                    ("AWS", "c7i.2xlarge; touch /tmp/unexpected")):
            with self.subTest(provider=provider, requested=requested), self.assertRaises(ValueError):
                config.resolve_instance_type(provider, requested)

    def test_cli_writes_resolved_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "output"
            result = subprocess.run([sys.executable, str(SCRIPTS / "ci-runner-config.py"),
                                     "--provider", "AWS"],
                                    env=os.environ | {"GITHUB_OUTPUT": str(output)},
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(output.read_text(), "instance_type=c7i.2xlarge\n")



class LinuxRunnerSetupTest(unittest.TestCase):
    def run_setup(self, missing_tools="", docker_installed=True, docker_ready=True,
                  tools="curl jq python3 rsync", architecture="x86_64",
                  expected_arch="x86_64", docker_access=True, expect_success=True):
        action = (SCRIPTS.parent / "actions/setup-linux-runner/action.yml").read_text()
        steps = re.findall(r"      run: \|\n((?:        .*\n|\n)+)", action)
        self.assertEqual(len(steps), 2)
        script = "\n".join(textwrap.dedent(step) for step in steps)
        # Execute the actual action twice with host commands stubbed: installation
        # changes availability, so the second pass must perform no mutations.
        prelude = r"""
function . { ID=ubuntu; VERSION_CODENAME=noble; }
uname() { echo "$TEST_ARCH"; }
dpkg() { echo amd64; }
curl() { printf 'curl %s\n' "$*" >> "$CALLS"; echo fixture-key; }
command() {
  if [[ "$1" == -v ]]; then
    if [[ "$2" == docker ]]; then [[ "$DOCKER_INSTALLED" == true ]]; return; fi
    if [[ " $MISSING_TOOLS " == *" $2 "* ]]; then return 1; fi
    return 0
  fi
  builtin command "$@"
}
docker() { [[ "$DOCKER_READY" == true && "$DOCKER_ACCESS" == true ]]; }
sudo() {
  printf '%s\n' "$*" >> "$CALLS"
  if [[ "$*" == *' apt-get install '* ]]; then
    MISSING_TOOLS=''
    [[ "$*" != *' docker-ce '* ]] || DOCKER_INSTALLED=true
  fi
  if [[ "$*" == *'systemctl enable --now docker' ]]; then DOCKER_READY=true; fi
  if [[ "$*" == *' tee '* ]]; then while IFS= read -r line; do :; done; fi
  return 0
}
"""
        with tempfile.TemporaryDirectory() as tmp:
            calls = Path(tmp) / "calls"
            calls.touch()
            env = os.environ | {"CALLS": str(calls), "MISSING_TOOLS": missing_tools,
                                "DOCKER_INSTALLED": str(docker_installed).lower(),
                                "DOCKER_READY": str(docker_ready).lower(),
                                "DOCKER_ACCESS": str(docker_access).lower(),
                                "REQUIRED_TOOLS": tools, "TEST_ARCH": architecture,
                                "EXPECTED_ARCH": expected_arch}
            result = subprocess.run(["bash", "-c", prelude + script +
                                     '\nprintf "SECOND PASS\\n" >> "$CALLS"\n' + script],
                                    env=env, capture_output=True, text=True)
            if not expect_success:
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("SECOND PASS", calls.read_text())
                return calls.read_text()
            self.assertEqual(result.returncode, 0, result.stderr)
            first, second = calls.read_text().split("SECOND PASS\n")
            self.assertEqual(second, "", "Second setup must reuse installed dependencies")
            return first

    def test_prepared_runner_skips_all_privileged_changes(self):
        self.assertEqual(self.run_setup(), "")

    def test_missing_tools_are_installed_without_changing_docker(self):
        calls = self.run_setup(missing_tools="jq rsync")
        self.assertIn("--no-install-recommends jq rsync", calls)
        self.assertIn("NEEDRESTART_MODE=l", calls)
        self.assertNotIn("docker", calls)

    def test_missing_docker_is_installed_once(self):
        calls = self.run_setup(docker_installed=False, docker_ready=False)
        self.assertIn("NEEDRESTART_MODE=l", calls)
        self.assertIn("docker-ce docker-ce-cli containerd.io docker-buildx-plugin", calls)
        self.assertLess(calls.index("--no-install-recommends curl ca-certificates"),
                        calls.index("curl -fsSL https://download.docker.com/linux/ubuntu/gpg"))
        self.assertIn("systemctl enable --now docker", calls)

    def test_existing_stopped_docker_is_started_without_installation(self):
        self.assertEqual(self.run_setup(docker_ready=False), "-n systemctl enable --now docker\n")

    def test_release_tools_on_both_architectures(self):
        for architecture in ("x86_64", "aarch64"):
            with self.subTest(architecture=architecture):
                calls = self.run_setup(missing_tools="make shasum", tools="make shasum",
                                       architecture=architecture, expected_arch="")
                self.assertEqual(calls.splitlines(), [
                    "-n apt-get update",
                    "-n env DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=l "
                    "apt-get install -y --no-install-recommends make libdigest-sha-perl",
                ])

    def test_benchmark_rejects_arm_before_installing(self):
        self.assertEqual(self.run_setup(missing_tools="jq", architecture="aarch64",
                                        expect_success=False), "")

    def test_inaccessible_docker_fails_even_after_starting_service(self):
        calls = self.run_setup(docker_access=False, expect_success=False)
        self.assertEqual(calls, "-n systemctl enable --now docker\n")


class AwsProvisionTest(unittest.TestCase):
    def test_host_policy_matches_aliyun_before_runner_activation(self):
        aliyun = load("aliyun_host_policy_test", "aliyun-ecs-runner-provision.py")
        ecs_script = aliyun.render_user_data("name", "label", "token", "owner/repo")
        aws_script = aws.render_user_data("name", "token", "owner/repo", "https://example.com/runner.tgz")
        start = ecs_script.index("# Mask systemd-oomd")
        end = ecs_script.index("free --human", start) + len("free --human")
        policy = ecs_script[start:end]
        self.assertIn(policy, aws_script)
        self.assertLess(aws_script.index(policy), aws_script.index("./svc.sh start"))
        self.assertLess(aws_script.index("OOMPolicy=continue"), aws_script.index("./svc.sh start"))
        self.assertLess(aws_script.index("./svc.sh install runner"), aws_script.index("service_name=$(cat .service)"))
        self.assertIn('"/etc/systemd/system/$service_name.d/oom.conf"', aws_script)

    def test_ubuntu_image_resolution_and_override(self):
        client = Mock()
        client.describe_images.return_value = {"Images": [
            {"ImageId": "ami-new", "CreationDate": "2026-09-04", "Name": "noble-new"},
            {"ImageId": "ami-old", "CreationDate": "2026-08-04", "Name": "noble-old"},
        ]}
        self.assertEqual(aws.resolve_image(client, "auto"), "ami-new")
        request = client.describe_images.call_args.kwargs
        self.assertEqual(request["Owners"], ["099720109477"])
        self.assertIn({"Name": "name", "Values": [
            "ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]}, request["Filters"])
        client.reset_mock()
        self.assertEqual(aws.resolve_image(client, "ami-pinned"), "ami-pinned")
        client.describe_images.assert_not_called()
        client.describe_images.return_value = {"Images": []}
        with self.assertRaisesRegex(ValueError, "No Canonical Ubuntu"):
            aws.resolve_image(client, "auto")

    def test_disk_size_and_architecture_fail_before_allocation(self):
        for client, pattern in ((client_with_image(size=500), "smaller than AMI"),
                                (client_with_image(arch="arm64"), "x86_64")):
            with self.subTest(pattern=pattern), patch.object(aws, "create_registration_token") as token:
                with self.assertRaisesRegex(ValueError, pattern):
                    aws.run_instance(client, provision_config())
                client.run_instances.assert_not_called()
                token.assert_not_called()

    def test_arm_instance_rejected_before_registration(self):
        client = client_with_image()
        client.describe_instance_types.return_value["InstanceTypes"][0]["ProcessorInfo"]["SupportedArchitectures"] = ["arm64"]
        with patch.object(aws, "create_registration_token") as token:
            with self.assertRaisesRegex(ValueError, "x86_64"):
                aws.run_instance(client, provision_config(instance_type="r8g.2xlarge"))
            token.assert_not_called()
        client.run_instances.assert_not_called()

    def test_create_request_and_recovery_tags(self):
        client = client_with_image()
        with patch.object(aws, "create_registration_token", return_value="short-lived-token"), \
             patch.object(aws, "runner_download", return_value="https://example.com/runner.tar.gz"):
            self.assertEqual(aws.run_instance(client, provision_config(system_disk_gib=100)), "i-test")
        request = client.run_instances.call_args.kwargs
        self.assertEqual(request["BlockDeviceMappings"], [{"DeviceName": "/dev/sda1", "Ebs": {
            "VolumeSize": 100, "VolumeType": "gp3", "Iops": 3000, "Throughput": 125,
            "DeleteOnTermination": True}}])
        self.assertEqual(request["ClientToken"], "ci-ec2-123-2")
        self.assertNotIn("InstanceMarketOptions", request)
        self.assertNotIn("IamInstanceProfile", request)
        for specification in request["TagSpecifications"]:
            tags = {t["Key"]: t["Value"] for t in specification["Tags"]}
            self.assertEqual(tags["managed-by"], "query-regression-ci")
            self.assertEqual(tags[aws.REPO_TAG], "owner/repo")
            self.assertEqual(tags["query-regression-run-id"], "123-2")
            self.assertEqual(tags["runner-ttl-hours"], "8")
        self.assertNotIn("secret", request["UserData"])
        self.assertIn("--token short-lived-token", request["UserData"])
        self.assertNotIn("apt-get install", request["UserData"])
        self.assertIn('for tool in git curl tar sudo; do command -v "$tool"; done', request["UserData"])
        self.assertLess(request["UserData"].index("usermod -aG docker runner"),
                        request["UserData"].index("./svc.sh start"))
        self.assertIn("visudo -cf /etc/sudoers.d/ci-runner", request["UserData"])
        self.assertLess(request["UserData"].index("$nrconf{override_rc}"),
                        request["UserData"].index("./svc.sh start"))
        check = subprocess.run(["bash", "-n"], input=request["UserData"], text=True, capture_output=True)
        self.assertEqual(check.returncode, 0, check.stderr)

    def test_partial_provision_keeps_outputs_and_console(self):
        client = client_with_image()
        client.get_waiter.return_value.wait.side_effect = TimeoutError("not running")
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "output"
            with patch.dict(os.environ, {"GITHUB_OUTPUT": str(output)}), patch.object(aws, "run_instance", return_value="i-test"):
                with self.assertRaises(TimeoutError):
                    aws.provision(client, provision_config())
            self.assertEqual(output.read_text().splitlines(), [
                "instance_id=i-test", "label=ci-ec2-123-2",
                "runner_name=ci-ec2-123-2"])
        client.get_console_output.assert_called_once()

    def test_online_poll_and_timeout(self):
        for online in (True, False):
            with self.subTest(online=online), patch.object(aws, "run_instance", return_value="i-test"), \
                 patch.object(aws, "find_runner_by_name", side_effect=[None, {"status": "online"}]), \
                 patch.object(aws.time, "sleep"), \
                 patch.object(aws.time, "monotonic", side_effect=[0, 1, 2 if online else 601]):
                client = client_with_image()
                if online:
                    self.assertEqual(aws.provision(client, provision_config()), 0)
                else:
                    with self.assertRaises(TimeoutError):
                        aws.provision(client, provision_config())
                client.get_console_output.assert_called_once()


class AwsTeardownTest(unittest.TestCase):
    NOW = datetime(2026, 9, 23, 10, tzinfo=timezone.utc)

    def setUp(self):
        sleeper = patch.object(teardown.time, "sleep")
        sleeper.start()
        self.addCleanup(sleeper.stop)

    def instance(self, identity="i-test", age=9, ttl="8"):
        tags = [{"Key": teardown.RUNNER_TAG, "Value": "ci-ec2-123-2"}]
        if ttl is not None:
            tags.append({"Key": teardown.TTL_TAG_KEY, "Value": ttl})
        return {"InstanceId": identity, "LaunchTime": self.NOW - timedelta(hours=age), "Tags": tags}

    def test_pagination_and_ownership_filters(self):
        client = Mock()
        client.get_paginator.return_value.paginate.return_value = [
            {"Reservations": [{"Instances": [self.instance("i-a")]}]},
            {"Reservations": [{"Instances": [self.instance("i-b")]}]},
        ]
        self.assertEqual([i["InstanceId"] for i in teardown.managed_instances(client, "owner/repo", "123-2")], ["i-a", "i-b"])
        self.assertEqual(client.get_paginator.return_value.paginate.call_args.kwargs["Filters"], [
            {"Name": "tag:managed-by", "Values": ["query-regression-ci"]},
            {"Name": "tag:github-repository", "Values": ["owner/repo"]},
            {"Name": "tag:query-regression-run-id", "Values": ["123-2"]},
        ])

    def test_sweep_expiry_and_missing_or_invalid_ttl(self):
        instances = [self.instance("expired", age=8), self.instance("fresh", age=7),
                     self.instance("invalid", ttl="bad"),
                     self.instance("missing-expired", age=4, ttl=None),
                     self.instance("missing-fresh", age=3, ttl=None)]
        with patch.object(teardown, "managed_instances", return_value=instances), \
             patch.object(teardown, "delete_instance", return_value=True) as delete, \
             patch.object(teardown, "deregister_runner", return_value=True) as unregister:
            self.assertEqual(teardown.teardown(Mock(), "owner/repo", "token", now=self.NOW), 0)
            self.assertEqual([c.args[1] for c in delete.call_args_list], ["expired", "missing-expired"])
            self.assertEqual(unregister.call_count, 2)

    def test_ttl_decisions_match_aliyun(self):
        aliyun = load("aliyun_ttl_policy_test", "aliyun-ecs-runner-teardown.py")
        for age, ttl in [(3, None), (4, None), (7, "8"), (8, "8"), (9, "8"),
                         (10, "bad"), (10, ""), (10, "0"), (200, "169"), (168, "168")]:
            instance = self.instance(age=age, ttl=ttl)
            created = instance["LaunchTime"].strftime("%Y-%m-%dT%H:%M:%SZ")
            expected = aliyun.expired_instance_names(
                [(instance["InstanceId"], "runner", created, ttl)], self.NOW, timedelta(hours=4))
            with self.subTest(age=age, ttl=ttl), \
                 patch.object(teardown, "managed_instances", return_value=[instance]), \
                 patch.object(teardown, "delete_instance", return_value=True) as delete, \
                 patch.object(teardown, "deregister_runner", return_value=True):
                self.assertEqual(teardown.teardown(Mock(), "owner/repo", "token", now=self.NOW), 0)
                self.assertEqual([call.args[1] for call in delete.call_args_list],
                                 [identity for identity, _ in expected])

    def test_targeted_cleanup_recovers_missing_outputs_without_waiting_for_ttl(self):
        with patch.object(teardown, "managed_instances", return_value=[self.instance(age=0)]), \
             patch.object(teardown, "delete_instance", return_value=True) as delete, \
             patch.object(teardown, "deregister_runner", return_value=True) as unregister:
            self.assertEqual(teardown.teardown(Mock(), "owner/repo", "token", run_id="123-2"), 0)
            delete.assert_called_once()
            unregister.assert_called_once_with("token", "owner/repo", "ci-ec2-123-2")

    def test_independent_cloud_and_github_cleanup_failures(self):
        for cloud_ok, github_result in ((False, True), (True, RuntimeError("GitHub unavailable"))):
            with self.subTest(cloud_ok=cloud_ok), \
                 patch.object(teardown, "managed_instances", return_value=[self.instance()]), \
                 patch.object(teardown, "delete_instance", return_value=cloud_ok) as delete, \
                 patch.object(teardown, "deregister_runner", side_effect=[github_result]) as unregister:
                self.assertEqual(teardown.teardown(Mock(), "owner/repo", "token", run_id="123-2"), 1)
                delete.assert_called_once()
                unregister.assert_called_once()

    def test_already_gone_instance_still_unregisters(self):
        with patch.object(teardown, "managed_instances", return_value=[]), \
             patch.object(teardown, "deregister_runner", return_value=True) as unregister:
            self.assertEqual(teardown.teardown(Mock(), "owner/repo", "token", run_id="123-2"), 0)
            unregister.assert_called_once()

    def test_retried_teardown_uses_original_instance_and_runner(self):
        client = Mock()
        client.get_paginator.return_value.paginate.return_value = [
            {"Reservations": [{"Instances": [self.instance()]}]},
        ]
        with patch.object(teardown, "delete_instance", return_value=True) as delete, \
             patch.object(teardown, "deregister_runner", return_value=True) as unregister:
            self.assertEqual(teardown.teardown(client, "owner/repo", "token", run_id="123-3",
                                         instance_id="i-test", runner_name="ci-ec2-123-2"), 0)
            filters = client.get_paginator.return_value.paginate.call_args.kwargs["Filters"]
            self.assertIn({"Name": "instance-id", "Values": ["i-test"]}, filters)
            self.assertFalse(any(f["Name"] == "tag:query-regression-run-id" for f in filters))
            delete.assert_called_once_with(client, "i-test")
            unregister.assert_called_once_with("token", "owner/repo", "ci-ec2-123-2")
        client.get_paginator.return_value.paginate.return_value = []
        with patch.object(teardown, "deregister_runner", return_value=True) as unregister:
            self.assertEqual(teardown.teardown(client, "owner/repo", "token", run_id="123-3",
                                         instance_id="i-test", runner_name="ci-ec2-123-2"), 0)
            unregister.assert_called_once_with("token", "owner/repo", "ci-ec2-123-2")

    def test_terminate_waits_and_handles_not_found(self):
        client = client_with_image()
        self.assertTrue(teardown.delete_instance(client, "i-test"))
        client.get_waiter.assert_called_with("instance_terminated")
        error = RuntimeError("gone")
        error.response = {"Error": {"Code": "InvalidInstanceID.NotFound"}}
        client.terminate_instances.side_effect = error
        with patch.object(teardown.time, "sleep"):
            self.assertTrue(teardown.delete_instance(client, "i-test"))

    def test_transient_not_found_is_retried(self):
        client = client_with_image()
        error = RuntimeError("not visible yet")
        error.response = {"Error": {"Code": "InvalidInstanceID.NotFound"}}
        client.terminate_instances.side_effect = [error, {}]
        self.assertTrue(teardown.delete_instance(client, "i-test"))
        self.assertEqual(client.terminate_instances.call_count, 2)

    def test_missing_tags_are_polled_before_cleanup(self):
        with patch.object(teardown, "managed_instances", side_effect=[[], [self.instance()]]), \
             patch.object(teardown, "delete_instance", return_value=True) as delete, \
             patch.object(teardown, "deregister_runner", return_value=True):
            self.assertEqual(teardown.teardown(Mock(), "owner/repo", "token", run_id="123-2"), 0)
            delete.assert_called_once()

    def test_github_system_exit_does_not_skip_other_instances(self):
        with patch.object(teardown, "managed_instances", return_value=[self.instance("i-a"), self.instance("i-b")]), \
             patch.object(teardown, "delete_instance", return_value=True) as delete, \
             patch.object(teardown, "deregister_runner", side_effect=[SystemExit("HTTP 403"), True]):
            self.assertEqual(teardown.teardown(Mock(), "owner/repo", "token", run_id="123-2"), 1)
            self.assertEqual([c.args[1] for c in delete.call_args_list], ["i-a", "i-b"])

class BenchmarkImagePullTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.env = dict(os.environ, PATH=f"{self.root}:{os.environ['PATH']}",
                        PULL_TEST_ROOT=str(self.root))
        self.tool("docker", '''
            echo "$*" >> "$PULL_TEST_ROOT/docker.log"
            count=$(wc -l < "$PULL_TEST_ROOT/docker.log")
            codes=${PULL_TEST_CODES:-0}
            code=$(printf '%s' "$codes" | cut -d, -f"$count")
            exit "${code:-0}"
        ''')
        self.tool("timeout", '''
            echo "$*" >> "$PULL_TEST_ROOT/timeout.log"
            shift 2
            if [[ ${PULL_TEST_TIMEOUT:-0} == 1 ]]; then exit 124; fi
            exec "$@"
        ''')
        self.tool("sleep", 'echo "$*" >> "$PULL_TEST_ROOT/sleep.log"')

    def tool(self, name, body):
        p = self.root / name
        p.write_text("#!/bin/bash\nset -eu\n" + textwrap.dedent(body))
        p.chmod(0o755)

    def lines(self, name):
        p = self.root / (name + ".log")
        return p.read_text().splitlines() if p.exists() else []

    def pull(self, codes, *args):
        self.env["PULL_TEST_CODES"] = codes
        return subprocess.run(["bash", str(SCRIPTS / "pull-benchmark-image.sh"), *args],
                              env=self.env, capture_output=True, text=True, timeout=5)

    def test_success_does_not_retry(self):
        result = self.pull("0", "registry/test@sha256:" + "a" * 64)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.lines("docker")), 1)
        self.assertEqual(self.lines("sleep"), [])
        self.assertTrue(self.lines("timeout")[0].startswith("--kill-after=10s 180s docker pull "))

    def test_transient_failure_then_success(self):
        result = self.pull("1,1,0", "registry/test:tag")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.lines("docker"), ["pull registry/test:tag"] * 3)
        self.assertEqual(self.lines("sleep"), ["10", "20"])
        self.assertIn("attempt 3/3", result.stderr)

    def test_exhaustion_preserves_failure(self):
        result = self.pull("1,1,7", "registry/test:tag")
        self.assertEqual(result.returncode, 7)
        self.assertEqual(len(self.lines("docker")), 3)
        self.assertEqual(self.lines("sleep"), ["10", "20"])

    def test_timeout_is_bounded_and_fatal(self):
        self.env["PULL_TEST_TIMEOUT"] = "1"
        result = self.pull("0", "registry/test:tag")
        self.assertEqual(result.returncode, 124)
        self.assertEqual(len(self.lines("timeout")), 3)
        self.assertEqual(self.lines("sleep"), ["10", "20"])

    def test_bad_arguments_do_not_call_docker(self):
        for args in ([], [""], ["--help"], ["a", "b"]):
            with self.subTest(args=args):
                self.assertEqual(self.pull("0", *args).returncode, 2)
        self.assertEqual(self.lines("docker"), [])

    def test_traces_prefetch_executes_catalog_refs_and_stops_on_failure(self):
        traces = (SCRIPTS.parent / 'workflows/tracesbench.yml').read_text()
        start = traces.index('    - name: Pull database images before generating data')
        end = traces.index('    - name: Generate selected dataset once')
        command = textwrap.dedent(traces[start:end].split('      run: |\n', 1)[1])
        helper = self.root / 'greptimedb/.github/scripts/pull-benchmark-image.sh'
        helper.parent.mkdir(parents=True)
        helper.write_text((SCRIPTS / helper.name).read_text())
        catalogs = self.root / 'o11ybench/workloads/tracesbench/catalogs'
        catalogs.mkdir(parents=True)
        images = [f'registry/{name}@sha256:' + 'a' * 64
                  for name in ('greptimedb', 'victoriatraces', 'tempo')]
        for name, image in zip(('greptimedb', 'victoriatraces', 'tempo'), images):
            (catalogs / f'{name}.json').write_text(json.dumps({'target_identity': {'image': image}}))
        self.tool('docker', '''
            echo "$*" >> "$PULL_TEST_ROOT/docker.log"
            if [[ $1 == pull && $2 == ${PULL_FAIL_IMAGE:-} ]]; then exit 1; fi
            if [[ $1 == image ]]; then printf '[{"RepoDigests":["greptime/greptimedb@sha256:%s"]}]\\n' "$(printf 'a%.0s' {1..64})"; fi
        ''')
        images[0] = 'greptime/greptimedb:v1.3.0-beta.1'
        self.env.update(METADATA_ROOT=str(self.root), GREPTIMEDB_TAG='v1.3.0-beta.1',
                        GITHUB_ENV=str(self.root / 'env'), BASELINE_GREPTIMEDB_TAG='v1.2.1')
        for selected, compare in ((('greptimedb',), False), (('tempo',), False),
                                  (('greptimedb', 'victoriatraces', 'tempo'), False),
                                  (('greptimedb',), True), (('greptimedb', 'victoriatraces', 'tempo'), True)):
            with self.subTest(selected=selected):
                self.env['TARGETS'] = ','.join(selected)
                self.env['COMPARE_GREPTIMEDB'] = str(compare).lower()
                (self.root / 'env').write_text('')
                (self.root / 'docker.log').unlink(missing_ok=True)
                result = subprocess.run(['bash', '-c', command], cwd=self.root, env=self.env,
                                        capture_output=True, text=True, timeout=5)
                self.assertEqual(result.returncode, 0, result.stderr)
                selected_images = [image for target, image in zip(('greptimedb', 'victoriatraces', 'tempo'), images)
                                   if target in selected]
                if compare:
                    selected_images.append('greptime/greptimedb:v1.2.1')
                self.assertEqual(self.lines('docker'),
                                 [call for image in selected_images for call in (f'pull {image}', f'image inspect {image}')])
                expected_env = 'GREPTIMEDB_IMAGE=greptime/greptimedb@sha256:' + 'a' * 64 + '\n'
                expected_env = expected_env if 'greptimedb' in selected else ''
                if compare:
                    expected_env += 'BASELINE_GREPTIMEDB_IMAGE=greptime/greptimedb@sha256:' + 'a' * 64 + '\n'
                self.assertEqual((self.root / 'env').read_text(), expected_env)
        (self.root / 'docker.log').unlink()
        self.env['PULL_FAIL_IMAGE'] = images[1]
        result = subprocess.run(['bash', '-c', command], cwd=self.root, env=self.env,
                                capture_output=True, text=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.lines('docker'), [f'pull {images[0]}', f'image inspect {images[0]}']
                         + [f'pull {images[1]}'] * 3)
        self.assertNotIn(f'pull {images[2]}', self.lines('docker'))

    def workflow_step(self, workflow, name, **env):
        text = (SCRIPTS.parent / "workflows" / (workflow + ".yml")).read_text()
        step = text.split("- name: " + name + "\n", 1)[1]
        command = re.split(r"^\s*-(?: name| uses):|^  \w+:$", step, maxsplit=1, flags=re.M)[0]
        command = textwrap.dedent(re.split(r"run: \|-?\n", command, maxsplit=1)[1])
        return subprocess.run(["bash", "-eo", "pipefail", "-c", command], cwd=self.root,
                              env=self.env | env, capture_output=True, text=True, timeout=5)

    def test_agent_measured_admission_pins_the_checked_runtime(self):
        digest = "runtime@sha256:" + "a" * 64
        sha = "b" * 40
        output = self.root / "output"
        self.env.update(RUNTIME_IMAGE="runtime:tag", O11YBENCH_REF=sha, GITHUB_OUTPUT=str(output),
                        INSPECT=json.dumps([{"Config": {"Labels": {"org.opencontainers.image.revision": sha}},
                                            "RepoDigests": [digest]}]))
        self.tool("docker", """
            echo "$*" >> "$PULL_TEST_ROOT/docker.log"
            if [[ $1 == image ]]; then echo "$INSPECT"; exit 0; fi
            [[ -z "${MISSING_FLAG:-}" || "$*" != *"$MISSING_FLAG"* ]]
        """)
        for profile, override, success in (
            ("P", {}, True), ("M", {}, True), ("S", {}, False),
            ("P", {"O11YBENCH_REF": "c" * 40}, False),
            ("M", {"MISSING_FLAG": "--loki-http-port)"}, False),
        ):
            with self.subTest(profile=profile, override=override):
                output.unlink(missing_ok=True)
                result = self.workflow_step("agent-observability", "Check measured adapter support",
                                            PROFILE=profile, **override)
                self.assertEqual(result.returncode == 0, success, result.stderr)
                self.assertEqual(output.exists(), success)
                if success:
                    self.assertEqual(output.read_text(), f"runtime_image={digest}\n")
                    result = self.workflow_step("agent-observability", "Validate dataset admission in runtime",
                                                PROFILE=profile, CHECKED_RUNTIME_IMAGE=digest)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(self.lines("docker")[-1], f"run --rm {digest} "
                                     f"scripts/logbench_agent_observability_measured.py --preflight-profile {profile}")

    def test_agent_comparison_preserves_original_output(self):
        self.env.update(OWNER="test", ARTIFACT_ROOT=str(self.root), RESOLVED_RUNTIME_IMAGE="test-image")
        for extra, missing in (("", ""), ("elasticsearch", ""), ("loki", ""), ("elasticsearch,loki", ""),
                               ("elasticsearch,loki", "elasticsearch"), ("elasticsearch,loki", "loki")):
            with self.subTest(extra=extra, missing=missing):
                for name in ("elasticsearch", "loki"):
                    summary = self.root / f"{name}-1/{name}-1/measured-summary.json"
                    summary.parent.mkdir(parents=True, exist_ok=True)
                    if name == missing:
                        summary.unlink(missing_ok=True)
                    else:
                        summary.touch()
                (self.root / "docker.log").unlink(missing_ok=True)
                result = self.workflow_step("agent-observability", "Compare the original three targets and selected additional targets",
                                            TARGETS="greptimedb,clickhouse,victorialogs," + extra)
                self.assertEqual(0, result.returncode, result.stderr)
                calls = self.lines("docker")
                self.assertEqual(len(calls), 2 if extra else 1)
                self.assertTrue(calls[0].endswith("--output /results/comparison.json"))
                if extra:
                    self.assertTrue(calls[1].endswith("--output /results/comparison-extended.json"))
                for target in ("elasticsearch", "loki"):
                    flag = f"--{target}-summary /results/{target}-1/{target}-1/measured-summary.json"
                    self.assertNotIn(flag, calls[0])
                    self.assertEqual(flag in calls[-1], target in extra and target != missing)

    def test_tempo_t06_is_opt_in_and_requires_tempo(self):
        self.env.update(greptimedb="true", victoriatraces="false", GREPTIMEDB_TAG="latest",
                        GITHUB_OUTPUT=str(self.root / "output"), INCLUDE_TEMPO_T06="true")
        for tempo, code in (("true", 0), ("false", 1)):
            result = self.workflow_step("tracesbench", "Validate selected targets", tempo=tempo)
            self.assertEqual(result.returncode, code, result.stderr)
        for enabled in ("false", "true"):
            self.tool("python3", 'echo "$*"')
            result = self.workflow_step("tracesbench", "Tempo load, correctness and benchmark", INCLUDE_TEMPO_T06=enabled)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("--stage target --target tempo", result.stdout)
            self.assertEqual("--include-tempo-t06" in result.stdout, enabled == "true")

    def test_trace_archive_includes_only_replay_metadata(self):
        run = self.root / "run"
        files = ["corpora/main/manifest.json", "corpora/main/files.jsonl", "expected/main.json",
                 "expected/main.execution.json", "runs/tempo/operations.jsonl", "s3/runs/greptimedb/run.json",
                 "s3/report/inputs/corpora/main/manifest.json", "baseline/s3/runs/greptimedb/run.json",
                 "metadata/runtime-image.json"]
        for name in files + ["corpora/main/part-000", "scratch/sort", "s3/scratch/sort", "s3/corpora/main/part-000"]:
            path = run / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(name)
        metadata = shutil.copytree(run / "metadata", self.root / "tracesbench-metadata")
        result = self.workflow_step("tracesbench", "Stage benchmark artifacts", RUN_ROOT=str(run),
                                    METADATA_ROOT=str(metadata), DATASET="main", RUNNER_TEMP=str(self.root))
        self.assertEqual(0, result.returncode, result.stderr)
        archive = self.root / "tracesbench-artifacts"
        self.assertEqual({str(p.relative_to(archive)): p.read_text() for p in archive.rglob("*") if p.is_file()},
                         {("report/inputs/" + n if n.startswith(("corpora/", "expected/")) else n): n for n in files})

    def test_general_logs_plan_before_provisioning(self):
        workflows = SCRIPTS.parent / "workflows"
        for name, workload, scales in (
            ("logbench", "logbench-lite", "smoke, standard, full"),
            ("searchbench", "searchbench", "smoke, standard, full"),
            ("logbench-hdfs", "logbench-hdfs", "smoke, standard"),
        ):
            with self.subTest(workflow=name):
                entry = (workflows / f"{name}.yml").read_text()
                self.assertIn("  workflow_dispatch:", entry)
                self.assertNotIn("pull_request:", entry)
                self.assertIn(f"options: [{scales}]\n        default: standard", entry)
                self.assertIn("uses: ./.github/workflows/general-logs.yml", entry)
                self.assertIn(f"workload: {workload}", entry)

        text = (workflows / "general-logs.yml").read_text()
        self.assertIn("  workflow_call:", text)
        self.assertNotIn("pull_request:", text)
        checkouts = [step for step in text.split("\n    - ") if "repository: GreptimeTeam/o11ybench" in step]
        self.assertEqual(len(checkouts), 2)
        for checkout in checkouts:
            self.assertIn("token: ${{ secrets.GH_PERSONAL_ACCESS_TOKEN }}", checkout)
            self.assertIn("persist-credentials: false", checkout)
        self.assertLess(text.index("scripts/run_general_logs.py"), text.index("  provision:"))
        self.assertLess(text.index("pull-benchmark-image.sh"), text.index("Load and check selected workloads"))
        self.assertIn('cmp "$ARTIFACT_ROOT/results/report.json" "$ARTIFACT_ROOT/report.json"', text)
        self.env.update(WORKLOAD="searchbench", SCALE="standard", O11YBENCH_REF="main",
                        GREPTIMEDB_TAG="latest", SYSTEM_DISK_GIB="auto",
                        BENCHMARK_TIMEOUT_MINUTES="360", JANITOR_TTL_HOURS="8", GITHUB_OUTPUT=str(self.root / "output"))
        for override in ({}, {"O11YBENCH_REF": "b" * 40}, {"O11YBENCH_REF": "unresolved"},
                         {"BENCHMARK_TIMEOUT_MINUTES": "361"}, {"JANITOR_TTL_HOURS": "7"}):
            with self.subTest(override=override):
                result = self.workflow_step("general-logs", "Validate inputs and runner budgets", **override)
                self.assertEqual(result.returncode == 0, not override or override == {"O11YBENCH_REF": "b" * 40})

    def test_workflows_pull_before_generation(self):
        workflows = SCRIPTS.parent / "workflows"
        agent = (workflows / "agent-observability.yml").read_text()
        traces = (workflows / "tracesbench.yml").read_text()
        long_range = (workflows / "vmbench-long-range.yml").read_text()
        for content in (agent, traces, long_range):
            self.assertNotIn("docker pull ", content)
        for reference in ("RUNTIME_IMAGE", "RESOLVED_RUNTIME_IMAGE", "reference"):
            self.assertIn(f'pull-benchmark-image.sh "${reference}"', long_range)
        self.assertLess(long_range.index('pull-benchmark-image.sh "$reference"'),
                        long_range.index('- name: Generate shared dataset and split target plans'))
        self.assertIn('pull-benchmark-image.sh "$reference"', agent)
        self.assertLess(agent.index('resolve_image runtime'), agent.index('- name: Generate dataset once'))
        self.assertIn('pull-benchmark-image.sh "$RUNTIME_IMAGE"', traces)
        self.assertIn('pull-benchmark-image.sh "$RESOLVED_RUNTIME_IMAGE"', traces)
        start = traces.index('    - name: Pull database images before generating data')
        end = traces.index('    - name: Generate selected dataset once')
        self.assertLess(start, end)
        step = traces[start:end]
        self.assertIn('IFS=, read -ra targets <<< "$TARGETS"', step)
        self.assertIn('for target in "${targets[@]}"', step)
        self.assertIn('o11ybench/workloads/tracesbench/catalogs/$target.json', step)
        self.assertIn('pull-benchmark-image.sh "$image"', step)
        self.assertIn('set -euo pipefail', step)
        self.assertNotIn('continue-on-error', step)


if __name__ == "__main__":
    unittest.main()
