import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';

const scripts = new URL('./', import.meta.url);

function fixture(t) {
  const cwd = mkdtempSync(join(tmpdir(), 'vitreon-review-'));
  t.after(() => rmSync(cwd, { recursive: true }));
  const git = (...args) => execFileSync('git', args, { cwd, encoding: 'utf8' }).trim();
  const commit = (message) => {
    git('-c', 'user.name=Test', '-c', 'user.email=test@example.invalid', 'commit',
      '--quiet', '--no-gpg-sign', '--allow-empty', '-m', message);
    return git('rev-parse', 'HEAD');
  };
  git('init', '--quiet');
  const baseSha = commit('base');
  const headSha = commit('candidate');
  const assignment = {
    baseSha,
    requirementIds: ['VT-03'],
    sections: ['crates/vitreon/src/transaction/scoped.rs'],
    acceptance: [{ id: 'retry', expectation: 'Check the retry behavior.' }],
    codexReview: { model: 'gpt-6.2-sol', effort: 'high' },
  };
  writeFileSync(join(cwd, 'assignment.json'), JSON.stringify(assignment));
  const assignmentBlob = git('hash-object', '-w', '--', 'assignment.json');
  const run = (name, args, options = {}) => spawnSync(
    process.execPath, [fileURLToPath(new URL(name, scripts)), ...args],
    { cwd, encoding: 'utf8', ...options },
  );
  return { cwd, baseSha, headSha, assignmentBlob, run, commit };
}

test('review launches use only the pinned assignment and candidate in a fresh context', (t) => {
  const { cwd, baseSha, headSha, assignmentBlob, run } = fixture(t);
  const launch = (overrides) => {
    const event = {
      cwd, hook_event_name: 'PreToolUse', tool_name: 'spawn_agent',
      tool_input: {
        task_name: 'vitreon_review_1', message: JSON.stringify({ assignmentBlob, headSha }),
        model: 'implementer-choice', reasoning_effort: 'low', fork_turns: 'all',
        ...overrides,
      },
    };
    const response = run('blind-review-hook.mjs', [], { input: JSON.stringify(event) });
    assert.equal(response.status, 0, response.stderr);
    return response.stdout ? JSON.parse(response.stdout).hookSpecificOutput : undefined;
  };

  const accepted = launch({ agent_type: 'implementer-notes', service_tier: 'priority' });
  assert.equal(accepted.permissionDecision, 'allow');
  assert.deepEqual(Object.keys(accepted.updatedInput).sort(),
    ['fork_turns', 'message', 'model', 'reasoning_effort', 'task_name']);
  assert.equal(accepted.updatedInput.fork_turns, 'none');
  assert.equal(accepted.updatedInput.model, 'gpt-6.2-sol');
  assert.equal(accepted.updatedInput.reasoning_effort, 'high');
  for (const id of [assignmentBlob, baseSha, headSha]) assert.ok(accepted.updatedInput.message.includes(id));

  assert.equal(launch({ task_name: 'implementation' }), undefined);
  assert.equal(launch({ task_name: 'vitreon_review_0' }).permissionDecision, 'deny');
  const rejected = launch({ message: JSON.stringify({ assignmentBlob, headSha, note: 'Looks safe.' }) });
  assert.equal(rejected.permissionDecision, 'deny');
  assert.match(rejected.permissionDecisionReason, /Retry with the corrected input/);
  assert.equal(launch({ message: JSON.stringify({ assignmentBlob: headSha, headSha }) }).permissionDecision, 'deny');
});

test('review gate matches acceptance evidence and the remote PR before invoking merge', (t) => {
  const { cwd, baseSha, headSha, assignmentBlob, run, commit } = fixture(t);
  const newerSha = commit('changed candidate');
  const result = { headSha, candidateIds: [], verdicts: [], acceptance: [] };
  const report = (acceptance) => {
    writeFileSync(join(cwd, 'review.json'), JSON.stringify({ ...result, acceptance }));
    return run('review-gate.mjs', ['approve', assignmentBlob, headSha, 'review.json']);
  };
  assert.notEqual(report([]).status, 0);
  const acceptance = [{ id: 'retry', status: 'PASSED', evidence: 'The test passed on the candidate.' }];
  writeFileSync(join(cwd, 'with-findings.json'), JSON.stringify({
    ...result, acceptance, candidateIds: ['1'], verdicts: [{
      id: '1', headSha, status: 'CONFIRMED', evidence: 'The API returns an incorrect value.',
      path: 'src/lib.rs', line: 1, requirement: 'VT-03', trigger: 'Retry',
      expected: 'Retain the assigned value.', actual: 'Change the assigned value.',
    }],
  }));
  const withFindings = run('review-gate.mjs', ['approve', assignmentBlob, headSha, 'with-findings.json']);
  assert.notEqual(withFindings.status, 0);
  assert.match(withFindings.stderr, /no confirmed findings/);
  const approval = report(acceptance);
  assert.equal(approval.status, 0, approval.stderr);
  assert.deepEqual(JSON.parse(approval.stdout), { assignmentBlob, baseSha, headSha, status: 'PASSED' });
  writeFileSync(join(cwd, 'receipt.json'), approval.stdout);
  assert.notEqual(run('review-gate.mjs', ['check', assignmentBlob, newerSha, 'receipt.json']).status, 0);

  writeFileSync(join(cwd, 'gh'), `#!/usr/bin/env node
const fs = require('node:fs');
const args = process.argv.slice(2);
fs.appendFileSync('gh.jsonl', JSON.stringify(args) + '\\n');
if (args[0] === 'pr' && args[1] === 'view') {
  console.log(JSON.stringify({ baseRefName: 'main', baseRefOid: process.env.TEST_BASE, headRefOid: process.env.TEST_HEAD }));
} else if (args[0] === 'api' && args[1].endsWith('/workflows/ci.yml/runs')) {
  console.log(process.env.TEST_RUNS);
} else if (args[0] === 'api' && args[1].endsWith('/jobs')) {
  console.log(process.env.TEST_JOBS);
} else if (args[0] === 'api' && args[1].endsWith('/pulls/123')) {
  console.log(process.env.TEST_PULL);
} else if (args[0] === 'api' && args[1] === 'user') {
  console.log(JSON.stringify({ login: process.env.TEST_OWNER }));
} else if (args[0] === 'api' && args.includes('POST')) {
  if (args[1].includes('/statuses/') && process.env.TEST_DENIED) process.exitCode = 1;
  console.log('{}');
} else if (args[0] !== 'pr' || args[1] !== 'merge') {
  process.exitCode = 1;
}
`, { mode: 0o700 });

  const ci = {
    id: 456, run_number: 8, run_attempt: 2, event: 'pull_request',
    head_sha: headSha, pull_requests: [{ number: 123 }], status: 'completed', conclusion: 'success',
  };
  const harness = { name: 'harness', status: 'completed', conclusion: 'success' };
  const rust = { ...harness, name: 'rust' };
  const repo = { full_name: 'Lfu001/vitreon' };
  const pull = {
    state: 'open', draft: false,
    base: { ref: 'main', sha: newerSha, repo },
    head: { ref: 'feature', sha: headSha, repo },
  };
  const integrate = (command, overrides, receipt = 'receipt.json') => run(
    'review-gate.mjs', [command, assignmentBlob, headSha, receipt, '123'],
    { env: { ...process.env, PATH: cwd + delimiter + process.env.PATH,
      TEST_BASE: baseSha, TEST_HEAD: headSha,
      TEST_RUNS: JSON.stringify({ workflow_runs: [ci] }),
      TEST_JOBS: JSON.stringify({ jobs: [harness, rust] }),
      TEST_PULL: JSON.stringify(pull), TEST_OWNER: 'Lfu001', ...overrides } },
  );
  const merge = (overrides, receipt) => integrate('merge', overrides, receipt);
  const queue = (overrides, receipt) => integrate('queue', overrides, receipt);
  const log = join(cwd, 'gh.jsonl');
  assert.notEqual(merge({}, 'missing.json').status, 0);
  assert.equal(existsSync(log), false);
  assert.notEqual(merge({ TEST_HEAD: newerSha }).status, 0);
  assert.notEqual(merge({ TEST_BASE: newerSha }).status, 0);
  for (const workflow_runs of [
    [],
    [{ ...ci, head_sha: newerSha }],
    [{ ...ci, pull_requests: [{ number: 124 }] }],
    [{ ...ci, event: 'push' }],
    [ci, { ...ci, run_number: 9, status: 'in_progress', conclusion: null }],
    [ci, { ...ci, run_number: 9, conclusion: 'failure' }],
  ]) {
    const rejected = merge({ TEST_RUNS: JSON.stringify({ workflow_runs }) });
    assert.notEqual(rejected.status, 0);
    assert.match(rejected.stderr, /latest CI workflow run/);
  }
  for (const jobs of [[], [{ ...harness, conclusion: 'skipped' }]]) {
    const rejected = merge({ TEST_JOBS: JSON.stringify({ jobs }) });
    assert.notEqual(rejected.status, 0);
    assert.match(rejected.stderr, /harness job must pass/);
  }
  assert.notEqual(queue({}, 'missing.json').status, 0);
  assert.notEqual(queue({ TEST_OWNER: 'other' }).status, 0);
  assert.notEqual(queue({ TEST_RUNS: JSON.stringify({ workflow_runs: [] }) }).status, 0);
  for (const jobs of [[rust], [harness], [harness, { ...rust, conclusion: 'skipped' }]]) {
    assert.notEqual(queue({ TEST_JOBS: JSON.stringify({ jobs }) }).status, 0);
  }
  for (const change of [
    { draft: true }, { state: 'closed' },
    { head: { ...pull.head, sha: newerSha } },
    { head: { ...pull.head, ref: 'release-plz-main' } },
    { head: { ...pull.head, ref: 'mergify/merge-queue/main/pr-123' } },
    { head: { ...pull.head, ref: '' } },
    { head: { ...pull.head, repo: { full_name: 'other/vitreon' } } },
    { base: { ...pull.base, repo: { full_name: 'other/vitreon' } } },
    { base: { ...pull.base, ref: 'other' } },
  ]) {
    assert.notEqual(queue({ TEST_PULL: JSON.stringify({ ...pull, ...change }) }).status, 0);
  }
  assert.doesNotMatch(readFileSync(log, 'utf8'), /"merge"|"POST"/);
  assert.notEqual(queue({ TEST_DENIED: 'yes' }).status, 0);
  assert.doesNotMatch(readFileSync(log, 'utf8'), /@mergifyio/);

  // The reviewed head can queue after main advances, but cannot merge directly.
  for (const ref of ['feature', 'feature/catalog', 'automation/fix-index']) {
    const queued = queue({ TEST_PULL: JSON.stringify({ ...pull, head: { ...pull.head, ref } }) });
    assert.equal(queued.status, 0, queued.stderr);
  }
  const writes = readFileSync(log, 'utf8').trim().split('\n').map(JSON.parse).slice(-2);
  assert.deepEqual(writes, [
    ['api', `repos/Lfu001/vitreon/statuses/${headSha}`, '--method', 'POST',
      '-f', 'state=success', '-f', 'context=vitreon-review', '-f', 'description=Independent review passed for PR #123'],
    ['api', 'repos/Lfu001/vitreon/issues/123/comments', '--method', 'POST', '-f', 'body=@mergifyio queue'],
  ]);
  assert.doesNotMatch(readFileSync(log, 'utf8'), /"merge"/);

  const accepted = merge({});
  assert.equal(accepted.status, 0, accepted.stderr);
  const actions = readFileSync(log, 'utf8').trim().split('\n').map(JSON.parse);
  assert.deepEqual(actions.slice(-4), [
    ['api', 'repos/{owner}/{repo}/actions/workflows/ci.yml/runs', '--method', 'GET',
      '-f', 'event=pull_request', '-f', `head_sha=${headSha}`, '-f', 'per_page=100'],
    ['api', 'repos/{owner}/{repo}/actions/runs/456/attempts/2/jobs'],
    ['pr', 'view', '123', '--json', 'baseRefName,baseRefOid,headRefOid'],
    ['pr', 'merge', '123', '--squash', '--match-head-commit', headSha],
  ]);
});
