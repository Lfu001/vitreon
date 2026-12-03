import { readFileSync } from 'node:fs';
import { readReviewAssignment } from './review-assignment.mjs';

function respond(permissionDecision, details) {
  process.stdout.write(JSON.stringify({
    hookSpecificOutput: { hookEventName: 'PreToolUse', permissionDecision, ...details },
  }) + '\n');
}

const event = JSON.parse(readFileSync(0, 'utf8'));
const input = event.tool_input;

if (event.hook_event_name === 'PreToolUse' && event.tool_name === 'spawn_agent' &&
    typeof input?.task_name === 'string' && input.task_name.startsWith('vitreon_review')) {
  try {
    if (!/^vitreon_review_[1-9]\d*$/.test(input.task_name)) {
      throw new Error('Use the task name vitreon_review_<attempt-number>.');
    }
    const request = JSON.parse(input.message);
    if (Object.keys(request ?? {}).sort().join(',') !== 'assignmentBlob,headSha') {
      throw new Error('Use only assignmentBlob and headSha in the JSON message.');
    }
    const { assignmentBlob, headSha } = request;
    const { baseSha, codexReview } = readReviewAssignment(event.cwd, assignmentBlob, headSha);

    respond('allow', {
      updatedInput: {
        task_name: input.task_name,
        fork_turns: 'none',
        ...(codexReview && { model: codexReview.model, reasoning_effort: codexReview.effort }),
        message: [
          'Review this candidate independently using the review-vitreon skill.',
          `Assignment blob: ${assignmentBlob}. Read it with git cat-file blob ${assignmentBlob}.`,
          `Compare base ${baseSha} with candidate ${headSha}. Use only the candidate commit as the code under review.`,
          'Return review results to the implementer who started this review.',
        ].join('\n'),
      },
    });
  } catch (error) {
    respond('deny', {
      permissionDecisionReason: `Blind review launch needs correction. ${error instanceof SyntaxError ? 'Use a JSON message containing assignmentBlob and headSha.' : error.message} Retry with the corrected input or report BLOCKED.`,
    });
  }
}
