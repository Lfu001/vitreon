import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { copyFileSync, existsSync, globSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, matchesGlob } from 'node:path';
import { test } from 'node:test';

const repo = new URL('../', import.meta.url);
const read = (path: string) => readFileSync(new URL(path, repo), 'utf8');
const markdownFiles = (directory: string) => globSync('**/*.md', { cwd: new URL(directory, repo) }).sort();

test('queue pushes trigger the same CI as main while releases stay on main', () => {
  const ci = read('.github/workflows/ci.yml');
  const branches: string[] = JSON.parse(ci.match(/^  push:\n    branches: (\[.*\])$/m)![1]);
  const triggers = (ref: string) => branches.some(pattern => matchesGlob(ref, pattern));
  assert.ok(triggers('main'));
  assert.ok(triggers('mergify/merge-queue/main/pr-42'));
  assert.ok(!triggers('feature/change'));
  assert.match(ci, /^  pull_request:$/m);
  for (const job of ['harness', 'rust']) {
    assert.ok(ci.includes(`  ${job}:\n    name: ${job}\n`));
  }
  assert.match(read('.github/workflows/release.yml'), /^  push:\n    branches: \[main\]$/m);
});

test('queue admission and merge share both mandatory CI checks', () => {
  const queue = read('.mergify.yml').split('queue_rules:')[1];
  const shared = queue.match(/^    queue_conditions: &([\w-]+)\n((?:      .*\n)+)    merge_conditions: \*\1$/m);
  assert.ok(shared, 'merge_conditions must reuse the queue_conditions list');
  const conditions = shared[2].split('\n');
  for (const job of ['harness', 'rust']) {
    assert.ok(conditions.includes(`      - check-success = @github-actions/${job}`), job);
  }
});

test('queue entry rechecks review and accepts only bot pushes as integration builds', () => {
  const rules = read('.mergify.yml');
  const [commands, queue] = rules.split('queue_rules:');
  assert.match(commands, /check-success = vitreon-review/);
  const branchFilters = queue.split('\n').map(line => line.trim()).filter(line => /^- -?head /.test(line));
  assert.deepEqual(branchFilters, ['- -head ~= ^release-plz-', '- -head ~= ^mergify/merge-queue/']);
  assert.match(queue, /- or:\n\s+- check-success = vitreon-review\n\s+- check-success = @github-actions\/queue-source/);
  const job = read('.github/workflows/ci.yml').split('  queue-source:\n')[1].split('\n  harness:')[0];
  assert.ok(job.includes("github.event_name == 'push' && startsWith(github.ref, 'refs/heads/mergify/merge-queue/') && github.event.deleted == false"));
  const command = job.match(/^ +run: (test .*)$/m)![1];
  for (const [actor, expected] of [['37929162', 0], ['1', 1]]) {
    const result = spawnSync('sh', ['-c', command], { env: { GITHUB_ACTOR_ID: String(actor) } });
    assert.equal(result.status, expected);
  }
});

test('both client configurations call the shared startup hook', () => {
  const source = JSON.parse(read('.apm/hooks/hooks.json')).hooks.SessionStart[0].hooks;
  const codex = JSON.parse(read('.codex/hooks.json')).hooks.SessionStart[0].hooks;
  const antigravity = JSON.parse(read('.agents/hooks.json')).apm.SessionStart;
  assert.deepEqual(codex, source);
  assert.deepEqual(antigravity, source);
});

test('Codex deploys the blind-review rewrite for spawn_agent', () => {
  const source = JSON.parse(read('.apm/hooks/hooks.json')).hooks.PreToolUse;
  const codex = JSON.parse(read('.codex/hooks.json')).hooks.PreToolUse;
  assert.deepEqual(codex, source);
  assert.equal(source[0].matcher, '^spawn_agent$');
  assert.equal(source[0].hooks[0].command, 'node scripts/blind-review-hook.mjs');
});

test('the deployed skills match their APM sources', () => {
  const sources = markdownFiles('.apm/skills/');
  const deployed = markdownFiles('.agents/skills/');
  assert.deepEqual(deployed, sources);
  for (const path of sources) {
    assert.equal(read(`.agents/skills/${path}`), read(`.apm/skills/${path}`), path);
  }
});

test('the review selector requires every verdict and publishes only confirmed findings', () => {
  const headSha = 'a'.repeat(40);
  const confirmed = {
    id: 'proved', headSha, status: 'CONFIRMED', evidence: 'The test reaches the return branch.',
    path: 'src/lib.rs', line: 12, requirement: 'VT-01', trigger: 'Empty input',
    expected: 'Return a validation error.', actual: 'Return an empty result.',
  };
  const unverified = {
    id: 'blocked', headSha, status: 'UNVERIFIED', evidence: 'The required platform was unavailable.',
  };
  const refuted = {
    id: 'ruled-out', headSha, status: 'REFUTED', evidence: 'The caller rejects the input.',
  };
  const verdicts = [confirmed, unverified, refuted];
  const candidateIds = verdicts.map(({ id }) => id);
  const run = (results: typeof verdicts) => spawnSync(process.execPath, ['scripts/select-review-findings.mjs'], {
    cwd: repo, input: JSON.stringify({ headSha, candidateIds, verdicts: results }), encoding: 'utf8',
  });

  const report = run(verdicts);
  assert.equal(report.status, 0, report.stderr);
  assert.deepEqual(JSON.parse(report.stdout), { headSha, findings: [confirmed], unverified: [unverified] });
  for (const [results, message] of [
    [[confirmed, unverified], /Missing verdicts/],
    [[...verdicts, confirmed], /duplicate verdict/],
    [[{ ...confirmed, headSha: 'b'.repeat(40) }, unverified, refuted], /matching commit/],
    [[{ ...confirmed, evidence: ' ' }, unverified, refuted], /and evidence/],
  ] satisfies [typeof verdicts, RegExp][]) {
    const error = run(results);
    assert.equal(error.status, 1);
    assert.equal(error.stdout, '');
    assert.match(error.stderr, message);
  }
});

test('the handoff hook reports presence without returning the handoff contents', (t) => {
  const root = mkdtempSync(join(tmpdir(), 'vitreon-hook-'));
  t.after(() => rmSync(root, { recursive: true }));
  mkdirSync(join(root, 'scripts'));
  const script = join(root, 'scripts', 'resume-work.mjs');
  copyFileSync(new URL('scripts/resume-work.mjs', repo), script);

  const run = (event: typeof codex | typeof antigravity) => execFileSync(process.execPath, [script], {
    input: JSON.stringify(event), encoding: 'utf8',
  });

  const codex = { cwd: root, hook_event_name: 'SessionStart', source: 'resume' };
  const antigravity = { workspacePaths: [root], conversationId: 'test' };
  assert.equal(run(codex), '');
  assert.equal(run(antigravity), '');

  writeFileSync(join(root, '.vitreon-handoff.md'), 'private handoff content');
  const codexOutput = JSON.parse(run(codex)).hookSpecificOutput;
  const antigravityOutput = JSON.parse(run(antigravity)).injectSteps[0].systemMessage;
  assert.equal(codexOutput.hookEventName, 'SessionStart');
  assert.match(codexOutput.additionalContext, /\.vitreon-handoff\.md/);
  assert.doesNotMatch(codexOutput.additionalContext, /private handoff content/);
  assert.equal(antigravityOutput.systemMessage, codexOutput.additionalContext);
});

function hasAnchor(text: string, fragment: string) {
  const heading = (title: string) => title.trim().toLowerCase()
    .replace(/[^\p{L}\p{N}\s_-]/gu, '')
    .replace(/\s/g, '-');

  return [...text.matchAll(/^#{1,6}\s+(.+)$/gm)].some((match) => heading(match[1]) === fragment)
    || [...text.matchAll(/\bid=["']([^"']+)["']/g)].some((match) => match[1] === fragment);
}

test('local links in the active harness guidance resolve', () => {
  const documents = [
    'AGENTS.md',
    ...markdownFiles('docs/development/').map((path) => `docs/development/${path}`),
    ...markdownFiles('.agents/skills/').map((path) => `.agents/skills/${path}`),
  ];
  for (const document of documents) {
    const from = new URL(document, repo);
    for (const [, path] of read(document).matchAll(/\[[^\]\n]*\]\(([^)\s]+)\)/g)) {
      const target = new URL(path, from);
      if (target.protocol !== 'file:') continue;
      assert.ok(existsSync(target), `${document}: missing target ${path}`);
      if (target.hash) {
        const fragment = decodeURIComponent(target.hash.slice(1));
        assert.ok(hasAnchor(readFileSync(target, 'utf8'), fragment), `${document}: missing anchor ${path}`);
      }
    }
  }
});

test('both clients receive the standalone development rules', () => {
  const body = read('.apm/instructions/development.instructions.md').split('\n---\n')[1].trim();
  assert.ok(body && read('AGENTS.md').includes(body));
  assert.equal(read('.agents/rules/development.md').trim(), '---\ntrigger: always_on\n---\n\n' + body);
});

test('the requirement index links each initial requirement to local tests', () => {
  const rows = read('docs/development/requirements.md').split('\n').filter(line => line.startsWith('| VT-'));
  for (let id = 1; id <= 10; id++) {
    const label = 'VT-' + String(id).padStart(2, '0');
    const row = rows.find(line => line.startsWith('| ' + label + ' '));
    assert.ok(row, label);
    assert.match(row, /\(\.\.\/\.\.\/crates\/(?:vitreon-acceptance-tests\/tests|vitreon\/src\/engine_tests)\/[^)]+\.rs\)/, label);
  }
});
