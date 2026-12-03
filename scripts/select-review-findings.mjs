import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

const statuses = new Set(['CONFIRMED', 'REFUTED', 'UNVERIFIED']);
const requiredFindingFields = ['path', 'requirement', 'trigger', 'expected', 'actual'];

function hasText(value) {
  return typeof value === 'string' && value.trim().length > 0;
}

export function selectFindings({ headSha, candidateIds, verdicts }) {
  if (typeof headSha !== 'string' || !/^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(headSha)) {
    throw new Error('headSha must be a full Git commit ID.');
  }
  if (!Array.isArray(candidateIds) || !candidateIds.every(hasText) ||
      new Set(candidateIds).size !== candidateIds.length || !Array.isArray(verdicts)) {
    throw new Error('Supply unique candidateIds and an array of verdicts.');
  }

  const pending = new Set(candidateIds);
  const findings = [];
  const unverified = [];
  for (const verdict of verdicts) {
    if (!verdict || !pending.delete(verdict.id)) {
      throw new Error(`Unexpected or duplicate verdict: ${verdict?.id}.`);
    }
    if (verdict.headSha !== headSha || !statuses.has(verdict.status) || !hasText(verdict.evidence)) {
      throw new Error(`Verdict ${verdict.id} needs the matching commit, a valid status, and evidence.`);
    }
    if (verdict.status === 'CONFIRMED') {
      if (!requiredFindingFields.every((field) => hasText(verdict[field])) ||
          !Number.isInteger(verdict.line) || verdict.line < 1) {
        throw new Error(`Confirmed verdict ${verdict.id} needs a location, requirement, trigger, and expected and actual behavior.`);
      }
      findings.push(verdict);
    }
    if (verdict.status === 'UNVERIFIED') unverified.push(verdict);
  }
  if (pending.size) throw new Error(`Missing verdicts: ${[...pending].join(', ')}.`);

  return { headSha, findings, unverified };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const report = selectFindings(JSON.parse(readFileSync(0, 'utf8')));
    process.stdout.write(JSON.stringify(report, null, 2) + '\n');
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
