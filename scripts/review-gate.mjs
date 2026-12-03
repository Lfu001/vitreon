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
  if (!jobs.some((job) => job.name === 'harness' && job.status === 'completed' && job.conclusion === 'success')) {
    throw new Error('The harness job must pass in the successful CI run before merging.');
  }
}

try {
  const [command, assignmentBlob, headSha, inputPath, pr, ...extra] = process.argv.slice(2);
  if (!['approve', 'check', 'merge'].includes(command) || !inputPath || extra.length ||
      (command === 'merge' ? !/^[1-9]\d*$/.test(pr ?? '') : pr !== undefined)) {
    throw new Error('Usage: review-gate.mjs approve|check <assignment-blob> <head-sha> <json-file>, or merge <assignment-blob> <head-sha> <receipt-file> <pr-number>.');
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
    if (command === 'merge') {
      requirePassingCi(pr, headSha);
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
