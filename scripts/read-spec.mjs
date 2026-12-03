import { execFileSync } from 'node:child_process';

const approvedCommit = 'c11b96af439ebf727f42e7a57e5df402c6680801';
const root = new URL('../', import.meta.url);
const directory = 'scratchpad/vitreon-design';

// These 1-based, inclusive ranges apply only to the immutable approved snapshot.
const sources = {
  atlas: {
    file: '14-decision-atlas.html',
    sections: {
      questions: [[26, 30]],
      product: [[31, 38]],
      placement: [[39, 50]],
      queries: [[51, 66], [75, 75]],
      'question-stream': [[67, 74]],
      transactions: [[76, 84]],
      migration: [[85, 106]],
      durability: [[107, 118]],
      compatibility: [[119, 125], [131, 132]],
      'question-backup': [[126, 130]],
      security: [[133, 139]],
      scope: [[140, 145]],
      provenance: [[146, 152]],
    },
  },
  api: {
    file: '15-rust-public-api.html',
    sections: {
      database: [[191, 208]],
      query: [[209, 249]],
      commands: [[250, 279], [307, 307]],
      crud: [[280, 306]],
      transaction: [[308, 330]],
      'return-values': [[331, 385]],
      errors: [[386, 395]],
      migration: [[396, 410]],
    },
  },
  handoff: {
    file: 'IMPLEMENTATION.md',
    sections: {
      implementation: [[5, 19]],
      'stream-contract': [[20, 28]],
      'storage-evidence': [[29, 38]],
      'deferred-api': [[39, 44]],
      evidence: [[45, 52]],
    },
  },
};

const args = process.argv.slice(2);
if (args.length === 1 && args[0] === '--list') {
  for (const [name, { sections }] of Object.entries(sources)) {
    for (const section of Object.keys(sections)) console.log(`${name}#${section}`);
  }
} else {
  try {
    if (args.length !== 1) throw new Error('Usage: node scripts/read-spec.mjs <source#section> | --list');
    const match = /^(atlas|api|handoff)#([a-z-]+)$/.exec(args[0]);
    const source = match && sources[match[1]];
    if (!source || !Object.hasOwn(source.sections, match[2])) {
      throw new Error(`Unknown section: ${args[0]}. Use --list to see available sections.`);
    }

    const text = execFileSync('git', ['show', `${approvedCommit}:${directory}/${source.file}`], {
      cwd: root,
      encoding: 'utf8',
    });
    const lines = text.split('\n');
    const excerpt = source.sections[match[2]].flatMap(([start, end]) => lines.slice(start - 1, end));
    process.stdout.write(excerpt.join('\n') + '\n');
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
