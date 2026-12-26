import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { hasText, readReviewAssignment, requireAncestor } from './review-assignment.mjs';
import { selectFindings } from './select-review-findings.mjs';

function issueReceipt(assignmentBlob, headSha, assignment, result) {
  const { findings } = selectFindings(result);
  if (result.headSha !== headSha || findings.length) {
    throw new Error('A matching review with no confirmed findings is required.');
  }

  const evidence = result.acceptance;
  if (!Array.isArray(evidence) || evidence.length !== assignment.acceptance.length ||
      !evidence.every((entry) => entry?.status === 'PASSED' && hasText(entry.evidence))) {
    throw new Error('Every assigned acceptance check needs passing evidence.');
  }
  const passed = new Set(evidence.map(({ id }) => id));
  if (!assignment.acceptance.every(({ id }) => passed.has(id))) {
    throw new Error('Acceptance evidence does not match the assignment.');
  }
  return { assignmentBlob, baseSha: assignment.baseSha, headSha, status: 'PASSED' };
}

function githubJson(...args) {
  return JSON.parse(execFileSync('gh', args, { encoding: 'utf8' }));
}

function requirePassingCi(pr, headSha) {
  const { workflow_runs: runs } = githubJson(
    'api', 'repos/{owner}/{repo}/actions/workflows/ci.yml/runs', '--method', 'GET',
    '-f', 'event=pull_request', '-f', `head_sha=${headSha}`, '-f', 'per_page=100',
  );
  const latest = runs
    .filter((run) => run.event === 'pull_request' && run.head_sha === headSha &&
      run.pull_requests.some(({ number }) => String(number) === pr))
    .sort((a, b) => b.run_number - a.run_number)[0];
  if (latest?.status !== 'completed' || latest.conclusion !== 'success') {
    throw new Error('The latest CI workflow run for this PR and candidate must succeed before merging.');
  }

  const { jobs } = githubJson(
    'api', `repos/{owner}/{repo}/actions/runs/${latest.id}/attempts/${latest.run_attempt}/jobs`,
  );
  for (const name of ['harness', 'rust']) {
    if (!jobs.some((job) => job.name === name && job.status === 'completed' && job.conclusion === 'success')) {
      throw new Error(`The ${name} job must pass in the successful CI run before merging.`);
    }
  }
}

function requestQueue(pr, headSha) {
  const repo = 'Lfu001/vitreon';
  const current = githubJson('api', `repos/{owner}/{repo}/pulls/${pr}`);
  if (current.state !== 'open' || current.draft !== false ||
      current.base.repo.full_name !== repo || current.base.ref !== 'main' ||
      current.head.repo?.full_name !== repo || !hasText(current.head.ref) ||
      current.head.ref.startsWith('release-plz-') || current.head.ref.startsWith('mergify/merge-queue/') ||
      current.head.sha !== headSha || githubJson('api', 'user').login !== 'Lfu001') {
    throw new Error('The owner can queue a reviewed, ready PR within Lfu001/vitreon targeting main. Release and queue branches are reserved.');
  }

  // The command restriction reads the status on the current head, even if
  // another commit arrived between inspecting the PR and posting the comment.
  githubJson('api', `repos/${repo}/statuses/${headSha}`, '--method', 'POST',
    '-f', 'state=success', '-f', 'context=vitreon-review', '-f', `description=Independent review passed for PR #${pr}`);
  const comment = githubJson('api', `repos/${repo}/issues/${pr}/comments`, '--method', 'POST',
    '-f', 'body=@mergifyio queue');
  console.log(`Queue request posted. Check Mergify's response on ${comment.html_url}`);
}

try {
  const [command, assignmentBlob, headSha, inputPath, pr, ...extra] = process.argv.slice(2);
  const integrate = ['queue', 'merge'].includes(command);
  if ((!integrate && !['approve', 'check'].includes(command)) || !inputPath || extra.length ||
      (integrate ? !/^[1-9]\d*$/.test(pr ?? '') : pr !== undefined)) {
    throw new Error('Usage: review-gate.mjs approve|check <assignment-blob> <head-sha> <json-file>, or queue|merge <assignment-blob> <head-sha> <receipt-file> <pr-number>.');
  }

  const assignment = readReviewAssignment(process.cwd(), assignmentBlob, headSha);
  const input = JSON.parse(readFileSync(inputPath, 'utf8'));
  if (command === 'approve') {
    process.stdout.write(JSON.stringify(issueReceipt(assignmentBlob, headSha, assignment, input)) + '\n');
  } else {
    if (input?.status !== 'PASSED' || input.assignmentBlob !== assignmentBlob ||
        input.baseSha !== assignment.baseSha || input.headSha !== headSha) {
      throw new Error('A passing review receipt for this assignment, base, and candidate is required.');
    }
    if (integrate) requirePassingCi(pr, headSha);
    if (command === 'queue') requestQueue(pr, headSha);
    if (command === 'merge') {
      const current = githubJson('pr', 'view', pr, '--json', 'baseRefName,baseRefOid,headRefOid');
      if (current.baseRefName !== 'main' || current.headRefOid !== headSha) {
        throw new Error('The PR must target main and match the reviewed commit.');
      }
      requireAncestor(process.cwd(), current.baseRefOid, headSha);
      execFileSync('gh', ['pr', 'merge', pr, '--squash', '--match-head-commit', headSha], {
        stdio: 'inherit',
      });
    }
  }
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
