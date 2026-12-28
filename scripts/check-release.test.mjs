import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

test('only a current, CI-tested alpha squash from the release bot passes preflight', (t) => {
  const cwd = mkdtempSync(join(tmpdir(), 'vitreon-release-'));
  t.after(() => rmSync(cwd, { recursive: true }));
  const git = (...args) => execFileSync('git', [
    '-c', 'user.name=Test', '-c', 'user.email=test@example.invalid', ...args,
  ], { cwd, encoding: 'utf8' }).trim();
  git('init', '-q', '-b', 'main');
  git('commit', '--no-gpg-sign', '--allow-empty', '-qm', 'base');
  const base = git('rev-parse', 'HEAD');
  git('commit', '--no-gpg-sign', '--allow-empty', '-qm', 'release');
  const sha = git('rev-parse', 'HEAD');
  const repo = { full_name: 'Lfu001/vitreon' };
  const pull = {
    user: { id: 41898282 }, merged_at: '2026-01-01T00:00:00Z', merge_commit_sha: sha,
    base: { ref: 'main', repo }, head: { ref: 'release-plz-2026-01-01T00-00-00Z', repo },
  };
  const version = '0.1.0-alpha.2';
  const packages = ['vitreon', 'vitreon-derive', 'vitreon-storage', 'vitreon-acceptance-tests']
    .map(name => ({ name, version, publish: name.endsWith('-tests') ? [] : ['crates-io'] }));

  writeFileSync(join(cwd, 'gh'), `#!/bin/sh
case "$*" in
  "api repos/$GITHUB_REPOSITORY/commits/$APPROVED_SHA/pulls") echo "$PULLS" ;;
  "run list -w ci.yml -b main -e push -c $APPROVED_SHA -L 1 --json conclusion --jq .[0].conclusion") echo "$CONCLUSION" ;;
  "api repos/$GITHUB_REPOSITORY/commits/main --jq .sha") echo "$MAIN" ;;
  *) exit 1 ;;
esac
`, { mode: 0o755 });
  writeFileSync(join(cwd, 'cargo'), `#!/bin/sh
test "$*" = "metadata --locked --no-deps --format-version 1" || exit 1
echo "$METADATA"
`, { mode: 0o755 });

  const check = (overrides = {}) => spawnSync('sh', [
    fileURLToPath(new URL('check-release.sh', import.meta.url)),
  ], { cwd, encoding: 'utf8', env: {
    PATH: cwd + delimiter + process.env.PATH, GITHUB_REPOSITORY: repo.full_name,
    APPROVED_SHA: sha, GITHUB_SHA: sha, MAIN: sha, CONCLUSION: 'success',
    PULLS: JSON.stringify([pull]), METADATA: JSON.stringify({ packages }), ...overrides,
  } });
  const valid = check();
  assert.equal(valid.status, 0, valid.stderr);
  const reject = overrides => assert.notEqual(check(overrides).status, 0, JSON.stringify(overrides));
  reject({ MAIN: base });
  reject({ APPROVED_SHA: base });
  reject({ GITHUB_SHA: base });
  reject({ CONCLUSION: 'failure' });
  reject({ PULLS: '[]' });
  for (const change of [
    { user: { id: 1 } }, { merged_at: null }, { merge_commit_sha: base },
    { base: { ref: 'other', repo } }, { head: { ref: 'fix', repo } },
    { head: { ...pull.head, repo: { full_name: 'fork/vitreon' } } },
  ]) reject({ PULLS: JSON.stringify([{ ...pull, ...change }]) });
  for (const invalid of [
    packages.map(pkg => ({ ...pkg, version: '0.1.0' })),
    [{ ...packages[0], version: '0.1.0-alpha.3' }, ...packages.slice(1)],
    packages.slice(1),
    packages.map(pkg => ({ ...pkg, publish: ['crates-io'] })),
  ]) reject({ METADATA: JSON.stringify({ packages: invalid }) });

  git('tag', 'v' + version, base);
  reject({});
});

test('only Cargo uploads, between preflight and release-plz tagging', () => {
  const read = path => readFileSync(new URL('../' + path, import.meta.url), 'utf8');
  const workflow = read('.github/workflows/release.yml');
  const [prepare, publish] = workflow.split('  publish:\n');
  assert.match(prepare, /command: release-pr\n/);
  for (const [, action] of workflow.matchAll(/uses: (\S+)/g)) assert.match(action, /@[0-9a-f]{40}$/);
  assert.match(publish, /environment: crates-io/);
  assert.match(publish, /id-token: write/);
  assert.match(publish, /github.actor_id == github.repository_owner_id && github.triggering_actor == github.repository_owner/);
  assert.match(publish, /github.ref == 'refs\/heads\/main' && github.ref_protected/);
  const command = 'cargo publish --locked --workspace --exclude vitreon-acceptance-tests --registry crates-io';
  assert.equal(workflow.match(/cargo publish/g)?.length, 1);
  let previous = -1;
  for (const step of ['sh scripts/check-release.sh', 'rust-lang/crates-io-auth-action@',
    command, 'CARGO_REGISTRY_TOKEN: ${{ steps.auth.outputs.token }}', 'command: release\n']) {
    const index = publish.indexOf(step);
    assert.ok(index > previous, step);
    previous = index;
  }
  const config = read('release-plz.toml');
  assert.match(config.split('[[package]]')[0], /^publish = false$/m);
  assert.doesNotMatch(config, /^publish = true$/m);
});
