import { execFileSync } from 'node:child_process';

export function isObjectId(value) {
  return typeof value === 'string' && /^(?:[a-f0-9]{40}|[a-f0-9]{64})$/.test(value);
}

export function hasText(value) {
  return typeof value === 'string' && value.trim().length > 0;
}

export function requireAncestor(cwd, baseSha, headSha) {
  if (!isObjectId(baseSha) || !isObjectId(headSha)) {
    throw new Error('A full base and candidate commit SHA are required.');
  }
  try {
    execFileSync('git', ['--no-replace-objects', 'merge-base', '--is-ancestor', baseSha, headSha], {
      cwd, stdio: ['ignore', 'pipe', 'pipe'],
    });
  } catch {
    throw new Error('The base must be available locally and be an ancestor of the candidate.');
  }
}

export function readReviewAssignment(cwd, assignmentBlob, headSha) {
  if (!isObjectId(assignmentBlob) || !isObjectId(headSha)) {
    throw new Error('Provide the full assignment blob ID and candidate commit SHA.');
  }

  const git = (...args) => execFileSync('git', ['--no-replace-objects', ...args], {
    cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'],
  });

  let assignment;
  try {
    if (git('cat-file', '-t', assignmentBlob).trim() !== 'blob') throw new Error();
    assignment = JSON.parse(git('cat-file', 'blob', assignmentBlob));
  } catch {
    throw new Error('The assignment must be an available Git blob containing JSON.');
  }

  const { baseSha, requirementIds, sections, acceptance, codexReview } = assignment ?? {};
  if (!isObjectId(baseSha) ||
      !Array.isArray(requirementIds) || !requirementIds.length || !requirementIds.every(hasText) ||
      !Array.isArray(sections) || !sections.every(hasText) ||
      !Array.isArray(acceptance) || !acceptance.length ||
      !acceptance.every((check) => hasText(check?.id) && hasText(check?.expectation)) ||
      new Set(acceptance.map(({ id }) => id)).size !== acceptance.length) {
    throw new Error('The assignment needs baseSha, requirementIds, sections, and uniquely identified acceptance expectations.');
  }
  if (codexReview !== undefined &&
      (!hasText(codexReview?.model) ||
       !['low', 'medium', 'high', 'xhigh', 'max', 'ultra'].includes(codexReview.effort))) {
    throw new Error('codexReview needs a model and a supported reasoning effort.');
  }

  try {
    if ([baseSha, headSha].some((sha) => git('cat-file', '-t', sha).trim() !== 'commit')) {
      throw new Error();
    }
  } catch {
    throw new Error('The assignment base and candidate must be available commits.');
  }
  requireAncestor(cwd, baseSha, headSha);
  return assignment;
}
