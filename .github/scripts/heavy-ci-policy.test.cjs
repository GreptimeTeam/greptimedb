const { readFileSync } = require('node:fs');
const { resolve } = require('node:path');
const assert = require('node:assert/strict');
const { test } = require('node:test');
const workflows = resolve(__dirname, '../workflows');
// Git for Windows may check the workflows out with CRLF.
const read = file => readFileSync(resolve(workflows, file), 'utf8').replaceAll('\r\n', '\n');
const integration = read('integration.yml');
const suites = ['fuzztest', 'unstable-fuzztest', 'distributed-fuzztest', 'distributed-fuzztest-with-chaos'];
const batchCron = '0 3,9,21 * * *';
const prerequisites = ['prepare-fuzz-targets', 'build-greptime-ci'];
function enabled(job, { event = 'pull_request', action = 'synchronize', draft = false, attempt = 1, profile = 'none', repository = 'GreptimeTeam/greptimedb', outputs = {}, results = {}, cancelled = false, workflow = integration, schedule, docsOnly } = {}) {
  const block = workflow.split(`  ${job}:\n`)[1].split(/\n  [a-z][\w-]*:/)[0];
  if (block.includes("needs['github-script-tests']")) {
    assert.match(block, /^    needs: \[.*github-script-tests.*\]/m);
  }
  const expression = block.match(/^    if: \$\{\{ (.+) \}\}/m)[1];
  // These job guards use only operators whose semantics match JS for this fixture.
  return new Function('github', 'inputs', 'needs', 'cancelled', `return (${expression});`)(
    { repository, event_name: event, event: { action, schedule, pull_request: { draft } }, run_attempt: attempt },
    { fuzz_profile: profile, ci_command: false },
    { scope: { outputs }, 'docs-only': { outputs: { result: docsOnly } }, ...Object.fromEntries(['github-script-tests', 'build', ...prerequisites].map(name => [name, { result: results[name] || 'success' }])) },
    () => cancelled
  );
}
test('fuzz event policy on ready PR admission and schedule, not every update', () => {
  for (const job of [...suites, ...prerequisites]) {
    for (const action of ['opened', 'ready_for_review']) assert.equal(enabled(job, { action }), true, job);
    for (const action of ['synchronize', 'reopened']) assert.equal(enabled(job, { action }), false, job);
    assert.equal(enabled(job, { event: 'schedule' }), true, job);
    assert.equal(enabled(job, { event: 'merge_group' }), false, job);
    assert.equal(enabled(job, { attempt: 2 }), false, job);
    assert.equal(enabled(job, { action: 'opened', draft: true }), false, job);
    assert.equal(enabled(job, { attempt: 2, draft: true }), false, job);
    assert.equal(enabled(job, { event: 'schedule', repository: 'fork/greptimedb' }), false, job);
  }
});
test('manual profiles select only their suite and all required build jobs', () => {
  const expected = { none: [], standalone: suites.slice(0, 2), distributed: [suites[2]], chaos: [suites[3]], all: suites };
  for (const [profile, jobs] of Object.entries(expected)) {
    assert.deepEqual(suites.filter(job => enabled(job, { event: 'workflow_dispatch', profile })), jobs);
    for (const job of prerequisites) assert.equal(enabled(job, { event: 'workflow_dispatch', profile }), profile !== 'none');
  }
});
test('core integration tests run on every ready PR update and on schedule', () => {
  for (const job of ['build', 'sqlness', 'compat', 'export-import-v2-e2e', 'run-multi-lang-tests']) {
    assert.equal(enabled(job), true, job);
    assert.equal(enabled(job, { draft: true }), false, job);
    assert.equal(enabled(job, { event: 'schedule' }), true, job);
  }
});
test('batch schedule runs the PR suites on main and leaves the rest to the nightly run', () => {
  const rust = read('rust.yml');
  for (const workflow of [rust, integration]) {
    assert.ok(workflow.includes(`- cron: "${batchCron}"`));
  }
  const batch = { event: 'schedule', schedule: batchCron };
  for (const job of ['build', 'sqlness', 'sqlness-kvbackend', 'compat', 'export-import-v2-e2e', 'run-multi-lang-tests']) {
    assert.equal(enabled(job, batch), true, job);
  }
  for (const job of ['clippy', 'test']) assert.equal(enabled(job, { ...batch, workflow: rust }), true, job);
  // The 23:00 run is one of the six-hourly runs, so it must report as well.
  for (const workflow of [rust, integration]) {
    assert.match(workflow, /^  report-scheduled:\n    if: \$\{\{ always\(\) && [^\n]*github\.event_name == 'schedule' \}\}/m);
  }
  for (const [workflow, jobs] of [
    [integration, [...suites, ...prerequisites, 'compat-extended']], [rust, ['coverage', 'check-windows', 'check-riscv64']],
  ]) {
    for (const job of jobs) {
      assert.equal(enabled(job, { ...batch, workflow }), false, job);
      assert.equal(enabled(job, { event: 'schedule', schedule: '0 15 * * *', workflow }), true, job);
    }
  }
});
test('merge groups run Clippy, and placeholders report only Integration CI checks', () => {
  const rust = read('rust.yml');
  const docs = read('docs.yml');
  const event = 'merge_group';
  assert.equal(enabled('clippy', { workflow: rust, event }), true);
  for (const job of ['test', 'coverage']) assert.equal(enabled(job, { workflow: rust, event }), false, job);
  assert.doesNotMatch(integration, /^  merge_group:/m);
  assert.equal(enabled('merge-queue-placeholders', { workflow: docs, event }), true);
  assert.equal(enabled('merge-queue-placeholders', { workflow: docs }), false);
  assert.equal(enabled('required-checks', { workflow: docs, event }), false);
  for (const [result, expected] of [['true', true], ['false', false], [undefined, false]]) {
    assert.equal(enabled('required-checks', { workflow: docs, docsOnly: result }), expected);
  }
  const listed = docs.split('  merge-queue-placeholders:\n')[1].matchAll(/^          - (.+)$/gm);
  assert.deepEqual([...listed].map(match => match[1]), [
    'Sqlness Test (Basic)', 'Sqlness Test (Remote WAL)', 'Sqlness Test (Flat format)',
    'Compatibility Test (recent releases)', 'GitHub Script Tests (Integration CI)',
    'Build GreptimeDB binaries (ubuntu-latest)'
  ]);
});
test('Windows compilation stays in Rust CI; test coverage remains in Nightly CI', () => {
  const rust = read('rust.yml');
  const nightly = read('nightly-ci.yml');
  assert.match(rust, /^  check-windows:/m);
  assert.doesNotMatch(rust, /^  test-windows:/m);
  assert.match(nightly, /^  test-on-windows:/m);
  assert.match(nightly, /^  sqlness-windows:/m);
  assert.match(nightly, /cargo nextest run -F dashboard/);
  assert.match(nightly, /^  workflow_dispatch:/m);
});

test('scope exclusions and dependency failures compose with the event policy', () => {
  const gates = {
    'prepare-fuzz-targets': 'any_fuzz', 'build-greptime-ci': 'build_ci_needed',
    fuzztest: 'fuzz_standalone', 'unstable-fuzztest': 'fuzz_unstable',
    'distributed-fuzztest': 'fuzz_distributed', 'distributed-fuzztest-with-chaos': 'fuzz_chaos'
  };
  for (const [job, gate] of Object.entries(gates)) {
    assert.equal(enabled(job, { action: 'opened', outputs: { [gate]: 'false' } }), false, job);
    assert.equal(enabled(job, { action: 'opened', outputs: {} }), true, job);
    assert.equal(enabled(job, { outputs: { [gate]: 'true' } }), false, job);
    assert.equal(enabled(job, { action: 'opened', cancelled: true }), false, job);
  }
  for (const job of suites) {
    for (const result of ['failure', 'skipped', 'cancelled']) {
      assert.equal(enabled(job, { action: 'opened', results: { 'prepare-fuzz-targets': result } }), false, job);
      const build = job === 'fuzztest' ? 'build' : 'build-greptime-ci';
      assert.equal(enabled(job, { action: 'opened', results: { [build]: result } }), false, job);
    }
  }
});

test('script tests must pass before any expensive integration job can start', () => {
  const jobs = ['build', 'sqlness', 'sqlness-kvbackend', 'export-import-v2-e2e',
    'run-multi-lang-tests', 'compat', ...prerequisites, ...suites];
  for (const job of jobs) {
    assert.equal(enabled(job, { action: 'opened' }), true, job);
    for (const result of ['failure', 'skipped', 'cancelled']) {
      assert.equal(enabled(job, { action: 'opened', results: { 'github-script-tests': result } }), false, job);
    }
  }
});

test('script tests gate expensive Rust and Checks jobs', () => {
  for (const [file, jobs] of [
    ['rust.yml', ['clippy', 'check-riscv64', 'check-windows', 'test', 'coverage']],
    ['checks.yml', ['check']]
  ]) {
    const workflow = read(file);
    for (const job of jobs) {
      const event = job === 'coverage' ? 'schedule' : 'workflow_dispatch';
      assert.equal(enabled(job, { workflow, event }), true, job);
      for (const result of ['failure', 'skipped', 'cancelled']) {
        assert.equal(enabled(job, { workflow, event, results: { 'github-script-tests': result } }), false, job);
      }
    }
  }
});

test('platform compilation runs only on schedule or manual dispatch', () => {
  const workflow = read('rust.yml');
  for (const job of ['check-windows', 'check-riscv64']) {
    for (const event of ['pull_request', 'merge_group']) {
      assert.equal(enabled(job, { workflow, event, action: 'opened' }), false, job);
    }
    for (const event of ['schedule', 'workflow_dispatch']) {
      assert.equal(enabled(job, { workflow, event }), true, job);
      assert.equal(enabled(job, { workflow, event, repository: 'fork/greptimedb' }), false, job);
    }
  }
});
