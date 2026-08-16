# Vitreon Decision Atlas Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a living HTML atlas that maps Vitreon's redesign domains, decision status, dependencies, and next questions.

**Architecture:** One standalone HTML page contains a canonical JSON domain model, a hand-authored inline-SVG dependency graph, and browser-side rendering/filtering for the decision matrix. A dependency-free Node verifier enforces graph/data/link invariants; the existing index and handoff link to the atlas.

**Tech Stack:** HTML5, CSS custom properties, inline SVG, vanilla JavaScript, Node.js built-ins.

## Global Constraints

- Do not create a git commit.
- Preserve the existing scratchpad pages and their relative links.
- No external JavaScript, CSS, font, image, or network dependency.
- Support explicit light/dark theme stamps and unstamped system theme.
- Communicate status through text and shape as well as color.
- Keep SQL/bindings, logical import/export, and daemon/network protocol explicitly deferred.

---

### Task 1: Materialize the checkpoint and create the failing verifier

**Files:**
- Restore: `scratchpad/vitreon-design/*` from commit `de58208`
- Create: `scratchpad/vitreon-design/verify-decision-atlas.mjs`

**Interfaces:**
- Consumes: checkpoint commit `de58208`
- Produces: verifier command `node scratchpad/vitreon-design/verify-decision-atlas.mjs`

- [ ] **Step 1: Restore the existing scratchpad into the current worktree**

Run:

```bash
git restore --source de58208 --worktree -- scratchpad/vitreon-design
```

Expected: all 13 existing HTML pages, `index.html`, and `HANDOFF.md` are available without changing the index or creating a commit.

- [ ] **Step 2: Write a verifier that expects the new atlas**

The verifier must read `14-decision-atlas.html`, extract JSON from `#domain-data`, and assert:

```js
assert.equal(domains.length, 25);
assert.deepEqual(countByStatus(domains), { decided: 5, open: 17, deferred: 3 });
assert.equal(new Set(domains.map(({ id }) => id)).size, domains.length);
for (const domain of domains) {
  assert.ok(["decided", "open", "deferred"].includes(domain.status));
  assert.ok(["initial", "future", "cross-cutting"].includes(domain.horizon));
  for (const dependency of domain.dependencies) assert.ok(ids.has(dependency));
}
```

It must also check graph-node coverage, all local source files, and links from `index.html` and `HANDOFF.md`.

- [ ] **Step 3: Run the verifier and confirm the expected failure**

Run:

```bash
node scratchpad/vitreon-design/verify-decision-atlas.mjs
```

Expected: failure because `14-decision-atlas.html` does not exist.

### Task 2: Build the Decision Atlas

**Files:**
- Create: `scratchpad/vitreon-design/14-decision-atlas.html`
- Test: `scratchpad/vitreon-design/verify-decision-atlas.mjs`

**Interfaces:**
- Consumes: the domain schema `{ id, name, layer, status, horizon, agreement, nextQuestion, dependencies, sources, frontier }`
- Produces: SVG nodes with `data-domain`, matrix records with `data-domain`, and hash IDs `#domain-id`

- [ ] **Step 1: Add the semantic shell and theme tokens**

Create the header, frontier summary, graph figure, filter controls, matrix region, deferred region, reading trail, error banner, empty state, and live region. Define complete light tokens in `:root`, dark system tokens in `@media (prefers-color-scheme: dark)` guarded by `:root:not([data-theme="light"])`, and explicit dark tokens in `:root[data-theme="dark"]`.

- [ ] **Step 2: Add the 25-domain JSON model**

Use exactly three statuses and exact IDs stable enough for URL hashes. Every open row includes a concrete next question; every deferred row names prerequisites; every decided row states the adopted contract and may name second-pass detail.

- [ ] **Step 3: Draw the dependency graph in inline SVG**

Use native shapes and labeled marker-ended edges. Each domain node is a focusable group with `role="button"`, an accessible label, `data-domain`, and a status mark. Keep the primary spine visible at rest and secondary dependency edges recessive.

- [ ] **Step 4: Implement matrix rendering and filtering**

Parse `#domain-data`, validate the model, render matrix records, and implement status/layer/horizon/search filters. Use a single `selectedDomainId` and functions named:

```js
validateModel(domains)
renderMatrix(domains)
applyFilters()
selectDomain(id, options)
resetAtlas()
```

- [ ] **Step 5: Implement graph/matrix synchronization**

Click, Enter, or Space on a node selects it. Selection highlights prerequisites and immediate dependents, dims unrelated nodes/edges, updates `location.hash`, focuses or scrolls the matching record when requested, and announces the selection through the live region.

- [ ] **Step 6: Run the verifier**

Run:

```bash
node scratchpad/vitreon-design/verify-decision-atlas.mjs
```

Expected: it may still fail only on index/handoff integration; domain and graph checks pass.

### Task 3: Integrate the atlas and verify the finished artifact

**Files:**
- Modify: `scratchpad/vitreon-design/index.html`
- Modify: `scratchpad/vitreon-design/HANDOFF.md`
- Test: `scratchpad/vitreon-design/verify-decision-atlas.mjs`

**Interfaces:**
- Consumes: `14-decision-atlas.html`
- Produces: a new scratchpad entry point and an updated continuation brief

- [ ] **Step 1: Add the atlas to the index**

Add page 14 ahead of the historical sequence as the current entry point, label it `設計正本`, and explain that pages 01–13 are decision history and detailed semantics.

- [ ] **Step 2: Update the handoff**

Record the 25-domain 5/17/3 classification, first five decision-frontier topics, and the rule that future sessions update the atlas before deepening a detail branch.

- [ ] **Step 3: Run structural verification**

Run:

```bash
node scratchpad/vitreon-design/verify-decision-atlas.mjs
```

Expected: `Decision Atlas verification passed: 25 domains, 5 decided, 17 open, 3 deferred.`

- [ ] **Step 4: Run browser verification**

Open the local HTML and check desktop light/dark themes, a 390px viewport, filters, search, graph/matrix synchronization, URL hashes, keyboard activation, and browser console errors.

- [ ] **Step 5: Inspect the final diff without committing**

Run:

```bash
git diff --check
git status --short
```

Expected: no whitespace errors; all changes remain uncommitted.
