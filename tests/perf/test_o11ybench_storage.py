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

"""Offline contracts for File/S3 benchmark arm selection."""
import importlib.util
import copy
import json
import os
import subprocess
import tarfile
import tempfile
import textwrap
from pathlib import Path
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('storage', ROOT / '.github/scripts/o11ybench-storage.py')
storage = importlib.util.module_from_spec(spec)
spec.loader.exec_module(storage)


class StorageTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop('GITHUB_STEP_SUMMARY', None)

    def test_trace_partial_query_audit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = root / 'report.json'
            summary = root / 'ci-summary.md'
            participant = dict(id='victoriatraces', target='victoriatraces', role='comparison')
            result = dict(participant='victoriatraces', health='recorded healthy snapshots',
                          queries=dict(T01=dict(status='passed'), T06=dict(status='failed', reason='HTTP 400'),
                                       T08=dict(status='unsupported')))
            data = dict(workloads=[dict(id='traces', participants=[participant],
                                       scenarios=[dict(id='main', results=[result])])])

            def run(payload, allow=True):
                report.write_text(json.dumps(payload))
                summary.write_text('original summary\n')
                return storage.audit(root, report, ['victoriatraces'], 'file',
                                     allow_trace_query_failures=allow)

            with self.assertRaisesRegex(ValueError, 'failed or unavailable'):
                run(data, allow=False)
            output = run(data)
            self.assertTrue(output['passed'])
            self.assertEqual(output['query_failures'], [dict(workload='traces', scenario='main',
                             participant='victoriatraces', query='T06', status='failed', reason='HTTP 400')])
            self.assertEqual(json.loads(report.read_text()), data)
            self.assertIn('not an all-pass query run', summary.read_text())
            self.assertIn('victoriatraces / T06: failed', summary.read_text())
            for workload in ('metrics', 'agent'):
                changed = copy.deepcopy(data)
                changed['workloads'][0]['id'] = workload
                with self.subTest(workload=workload), self.assertRaisesRegex(ValueError, 'failed or unavailable'):
                    run(changed)
            for status in ('failed', 'unsupported'):
                changed = copy.deepcopy(data)
                changed['workloads'][0]['scenarios'][0]['results'][0]['queries']['T01']['status'] = status
                with self.subTest(status=status), self.assertRaisesRegex(ValueError, 'no successful'):
                    run(changed)
            for health in (None, 'unhealthy', 'incomplete health snapshots'):
                changed = copy.deepcopy(data)
                changed['workloads'][0]['scenarios'][0]['results'][0]['health'] = health
                with self.subTest(health=health), self.assertRaisesRegex(ValueError, 'unhealthy trace evidence'):
                    run(changed)
            changed = copy.deepcopy(data)
            changed['workloads'][0]['scenarios'][0]['results'][0]['queries']['T06']['status'] = 'unavailable'
            with self.assertRaisesRegex(ValueError, 'failed or unavailable'):
                run(changed)
            changed = copy.deepcopy(data)
            changed['workloads'][0]['scenarios'][0]['results'] = []
            with self.assertRaisesRegex(ValueError, 'missing trace participant'):
                run(changed)
            changed['workloads'][0]['scenarios'] = []
            with self.assertRaisesRegex(ValueError, 'missing trace scenarios'):
                run(changed)
            manifest = root / 'o11ybench/target/run-manifest.json'
            manifest.parent.mkdir(parents=True)
            manifest.write_text('{"status":"failed"}')
            with self.assertRaisesRegex(ValueError, 'incomplete target manifest'):
                run(data)

    def test_known_log_resource_limits(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = root / 'report.json'
            summary = root / 'ci-summary.md'
            participant = dict(id='loki', target='loki', role='comparison')

            def run(workload, status, reason, healthy=True):
                queries = dict(Q01=dict(status=status, reason=reason))
                if status != 'skipped':
                    queries['Q02'] = dict(status='passed')
                health = 'recorded healthy snapshots' if healthy else 'incomplete health snapshots'
                result = dict(participant='loki', health=health, queries=queries)
                data = dict(workloads=[dict(id=workload, participants=[participant],
                                            scenarios=[dict(id='standard', results=[result])])])
                report.write_text(json.dumps(data))
                summary.write_text('')
                return storage.audit(root, report, ['loki'], 'file')

            for args in [('agent', 'failed', 'Query timeout (1/6 completed, 120s)'),
                         ('searchbench', 'timeout', 'Query timeout'),
                         ('logbench-hdfs-v1', 'failed', 'Query OOM'),
                         ('logbench-lite', 'skipped', 'Load validation timeout', False),
                         ('logbench-lite', 'skipped', 'Database OOM-killed', False)]:
                with self.subTest(args=args):
                    output = run(*args)
                    self.assertEqual(output['query_failures'][0]['reason'], args[2])
                    self.assertIn('loki / Q01: ' + args[1], summary.read_text())
            for args in [('agent', 'failed', 'Query OOM', False), ('agent', 'failed', 'HTTP 400'),
                         ('searchbench', 'incorrect', 'Query OOM'), ('searchbench', 'skipped', 'unknown'),
                         ('metrics', 'failed', 'Query OOM'), ('agent', 'skipped', 'Load validation timeout')]:
                with self.subTest(args=args), self.assertRaises(ValueError):
                    run(*args)

    def test_trace_partial_query_workflow_scope(self):
        for name in ('tracesbench', 'agent-observability', 'vmbench-long-range'):
            text = (ROOT / '.github/workflows' / (name + '.yml')).read_text()
            self.assertEqual(text.count('--allow-trace-query-failures'), int(name == 'tracesbench'))

    def test_admission(self):
        self.assertEqual(storage.validate({}), 'file')
        env = dict(GREPTIMEDB_STORAGE='both', RUN_GREPTIMEDB='true', PROVIDER='AWS',
                   S3_BUCKET='test', S3_REGION='us-east-1', RUNNER_REGION='us-east-1')
        self.assertEqual(storage.validate(env), 'both')
        for key, value in [('PROVIDER', 'Aliyun'), ('RUNNER_REGION', 'us-west-2'),
                           ('S3_BUCKET', ''), ('RUN_GREPTIMEDB', 'false'), ('GREPTIMEDB_STORAGE', 'invalid')]:
            with self.assertRaises(ValueError):
                storage.validate(dict(env, **{key: value}))
    def test_execution_must_not_expand_arms(self):
        command = ['runner', '--stage', 'target', '--root', '/run', '--owner', 'owner']
        with self.assertRaises(ValueError):
            storage.commands(command, 'both')

    def test_metrics_split_preserves_data_and_target_contract(self):
        plan = dict(output_root='/tmp/o11ybench-test', run_id='test',
                    data=dict(generate=True, data_home='/tmp/o11ybench-test/data'),
                    targets=[dict(name='greptimedb', storage=dict(type='file')),
                             dict(name='greptimedb-s3', storage=dict(type='s3', root='owned/prefix/')),
                             dict(name='prometheus', kind='prometheus'),
                             dict(name='openobserve', kind='openobserve')],
                    vmbench_oracle=dict(target='prometheus', directory='/tmp/o11ybench-test/prometheus-oracle'),
                    report=dict(root='old', index_html='old/index.html'),
                    artifacts=dict(run_manifest='old/run-manifest.json'),
                    query=dict(modes=['serial'], serial_tries=5))
        original = copy.deepcopy(plan)
        children = storage.split_metrics(plan)
        self.assertEqual(plan, original)
        self.assertEqual(set(children), {'greptimedb', 'greptimedb-s3', 'prometheus', 'openobserve'})
        for name, child in children.items():
            self.assertEqual(child['vmbench_oracle'], plan['vmbench_oracle'])
            self.assertEqual(child['query'], plan['query'])
            self.assertEqual(child['data'], dict(plan['data'], generate=False))
            self.assertEqual(len(child['targets']), 1)
            self.assertEqual(child['targets'][0]['name'], name)
            self.assertEqual(child['output_root'], '/tmp/o11ybench-test/o11ybench/o11ybench-' + name)
            self.assertTrue(child['report']['root'].startswith(child['output_root']))
        self.assertNotEqual(children['greptimedb']['run_id'], children['greptimedb-s3']['run_id'])

    def test_prometheus_workflow_wiring(self):
        text = (ROOT / '.github/workflows/vmbench-long-range.yml').read_text()
        step = text.split('    - name: Load and benchmark Prometheus\n', 1)[1].split('    - name:', 1)[0]
        self.assertIn("steps.generate.outcome == 'success' && inputs.run_prometheus", step)
        self.assertIn('target: prometheus', step)
        self.assertIn('for target in greptimedb victoriametrics prometheus;', text)
        cleanup = text.split('    - name: Clean up owned containers', 1)[1].split('    - name:', 1)[0]
        self.assertIn("'.targets[].name'", cleanup)
        self.assertIn('label=o11ybench.run-id=$run_id', cleanup)
        generate = text.split('    - name: Generate shared dataset and split target plans', 1)[1].split('    - name:', 1)[0]
        self.assertNotIn('vmbench-target', generate)
        reference = text.split('    - name: Record Prometheus reference and benchmark it', 1)[1].split('    - name:', 1)[0]
        self.assertIn("env.EXTENDED_METRICS == 'true'", reference)
        self.assertIn('target: prometheus', reference)
        self.assertLess(text.index('Record Prometheus reference'), text.index('Load and benchmark Baseline GreptimeDB'))
        self.assertIn("env.EXTENDED_METRICS != 'true'", step)
        for target in ('clickhouse', 'openobserve', 'm3db'):
            self.assertIn('target: ' + target, text)
            self.assertIn(f'{target}:name={target},image=', text)

    def test_target_checkpoint(self):
        action = (ROOT / '.github/actions/vmbench-target/action.yml').read_text()
        self.assertIn('metrics-run --target "$TARGET"', action)
        stage = action.split('    - name: Stage target checkpoint', 1)[1].split('    - name:', 1)[0]
        self.assertIn('if: always()', stage)
        script = textwrap.dedent(stage.split('run: |', 1)[1])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'run-warm'
            files = ['generation.json', 'data/summary.json', 'metadata/runtime-image.json',
                     'o11ybench/o11ybench-prometheus/run-manifest.json', 'prometheus-oracle/reference.json']
            for name in files + ['data/raw.bin', 'o11ybench/o11ybench-prometheus/db-data/table',
                                 'o11ybench/o11ybench-m3db/run-manifest.json']:
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).touch()
            env = dict(os.environ, TARGET='prometheus', RUNNER_TEMP=tmp, ARTIFACT_ROOT=tmp + '/run')
            subprocess.run(['bash', '-ec', script], env=env, check=True)
            with tarfile.open(Path(tmp) / 'prometheus.tar') as archive:
                self.assertCountEqual([f.name for f in archive if f.isfile()], files)

    def test_failure_summary_survives_an_incomplete_benchmark(self):
        for name, root in (('vmbench-long-range', '$ARTIFACT_ROOT-warm'), ('tracesbench', '$RUN_ROOT'),
                           ('general-logs', '$ARTIFACT_ROOT'), ('agent-observability', '$ARTIFACT_ROOT')):
            with self.subTest(name=name):
                text = (ROOT / '.github/workflows' / (name + '.yml')).read_text()
                step = text.split('- name: Report query failures', 1)[1].split('- name:', 1)[0]
                self.assertIn('if: always()', step)
                self.assertIn('shell: bash', step)
                self.assertIn(f'query_failures.py "{root}" | tee -a "{root}/ci-summary.md" >> "$GITHUB_STEP_SUMMARY"', step)

    def test_metrics_oracle_exclusions_require_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = root / 'report.json'
            (root / 'ci-summary.md').write_text('')
            evidence = dict(stage='prometheus_oracle', response_sha256='a' * 64, comparison_sha256='b' * 64)
            participant = dict(id='m3db', target='m3db', role='comparison')
            query = dict(status='failed', reason='HTTP 400', evidence=evidence)
            result = dict(participant='m3db', health='recorded healthy snapshots', queries={'Q05': query})
            scenario = dict(id='serial', context=dict(oracle_id='a' * 64, dataset_id='b' * 64), results=[result])
            workload = dict(id='metrics', participants=[participant], scenarios=[scenario])

            def run():
                report.write_text(json.dumps(dict(workloads=[workload])))
                return storage.audit(root, report, ['m3db'], 'file')

            for status in ('unsupported', 'incorrect', 'failed'):
                query['status'] = status
                self.assertEqual(run()['oracle_exclusions'], [dict(scenario='serial', participant='m3db',
                                 query='Q05', status=status, reason='HTTP 400')])
            for field in tuple(evidence):
                saved = evidence.pop(field)
                with self.subTest(missing=field), self.assertRaisesRegex(ValueError, 'missing measurement'):
                    run()
                evidence[field] = saved
            query.update(status='timeout', reason='Query timeout during warmup', evidence={'stage': 'warmup'})
            with self.assertRaisesRegex(ValueError, 'missing measurement'):
                run()
            query['evidence']['raw_attempts_sha256'] = 'c' * 64
            self.assertEqual(run()['query_failures'][0]['query'], 'Q05')
            query.update(reason='HTTP 400', evidence=evidence)
            query['status'] = 'unavailable'
            with self.assertRaisesRegex(ValueError, 'missing measurement'):
                run()
            query['status'] = 'failed'
            del scenario['context']['oracle_id']
            with self.assertRaisesRegex(ValueError, 'no successful'):
                run()

    def test_missing_s3_arm_is_not_a_success(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = root / 'report.json'
            report.write_text(json.dumps(dict(workloads=[dict(participants=[
                dict(target='greptimedb', role='candidate', storage=dict(type='file'))], scenarios=[])])))
            with self.assertRaisesRegex(ValueError, 'participant mismatch'):
                storage.audit(root, report, ['greptimedb'], 'both')

    def test_s3_summary_is_explicit_when_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            text = storage.summary('agent', Path(tmp), ['greptimedb'], 'benchmark', 'both')
            self.assertIn('GreptimeDB File', text)
            self.assertIn('GreptimeDB S3', text)
            self.assertIn('S3 cleanup: **failed / unavailable**', text)

    def test_cleanup_both(self):
        command = ['runner', '--stage', 'cleanup', '--root', '/run', '--owner', 'owner']
        calls = storage.commands(command, 'both')
        self.assertEqual(len(calls), 2)
        self.assertTrue(all('--greptimedb-storage' not in c for c in calls))
    def test_cleanup_s3_only_still_visits_primary_competitors(self):
        command = ['runner', '--stage', 'cleanup', '--root', '/run', '--owner', 'owner']
        calls = storage.commands(command, 's3')
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1][calls[1].index('--root') + 1], '/run/s3')

    def test_workflow_wiring(self):
        for name in ('agent-observability', 'tracesbench', 'vmbench-long-range'):
            text = (ROOT / '.github/workflows' / (name + '.yml')).read_text()
            self.assertIn('options: [file, s3, both]', text)
            self.assertIn('o11ybench-storage.py validate', text)
            self.assertIn('o11ybench-storage.py audit', text)
            self.assertIn('ci-summary.md', text)
            self.assertIn('AWS_SECRET_ACCESS_KEY:', text)
            self.assertNotIn('o11ybench-storage.py run -- bash o11ybench/scripts/run-agent-observability.sh --stage target', text)
            if name == 'vmbench-long-range':
                self.assertIn('name: Load and benchmark GreptimeDB File', text)
                self.assertIn('name: Load and benchmark GreptimeDB S3', text)
                self.assertIn('metrics-prepare', text)
                self.assertIn('metrics-validate', text)
            else:
                self.assertIn('--stage target --greptimedb-storage file', text)
                self.assertIn('--stage target --greptimedb-storage s3', text)


if __name__ == '__main__':
    unittest.main()
