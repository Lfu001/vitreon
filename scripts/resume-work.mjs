import { existsSync, readFileSync } from 'node:fs';

const handoff = new URL('../.vitreon-handoff.md', import.meta.url);

if (existsSync(handoff)) {
  const event = JSON.parse(readFileSync(0, 'utf8'));
  const context = 'This worktree contains .vitreon-handoff.md. When resuming, reconcile the handoff with the current Git state.';
  const output = Array.isArray(event.workspacePaths)
    ? { injectSteps: [{ systemMessage: { systemMessage: context } }] }
    : { hookSpecificOutput: { hookEventName: 'SessionStart', additionalContext: context } };

  process.stdout.write(JSON.stringify(output) + '\n');
}
