# Vitreon Decision Atlas Design

Updated: 2026-08-14

## Purpose

Create one living HTML entry point for the Vitreon redesign. It must let a single maintainer answer three questions without re-reading every exploratory page:

1. Which high-level decisions are already settled?
2. Which decisions must be made before downstream work can proceed?
3. Which questions are intentionally deferred, and what do they depend on?

The atlas is a design-control surface, not a product or marketing page. It complements the detailed HTML pages and does not replace their decision history.

## Scope

The map centers the initial Rust-native, single-process embedded database. SQL, other language bindings, daemon/network access, and logical import/export appear only as future boundaries. Exact Rust APIs, lock types, syntax, and other second-pass details remain outside this page.

## Information architecture

The page is one vertical artifact with five regions:

1. **Decision frontier** — status totals and the five highest-leverage open decisions.
2. **Dependency map** — a left-to-right inline-SVG graph of decision precedence.
3. **Runtime lifecycle** — a narrow `locate/open → bind → compile → execute → commit → recover/operate` reference flow aligned with the layers.
4. **Decision matrix** — the authoritative per-domain record: layer, status, horizon, dependencies, adopted facts, next question, and source pages.
5. **Deferred decisions and reading trail** — deliberately postponed topics and existing HTML grouped by design area.

JavaScript is allowed and used for filtering, graph/matrix synchronization, dependency highlighting, search, and URL-hash state. All domain records live in one JSON block. The page shows a visible error state if the graph and data model disagree.

## Domain model

### Layers

1. **Product envelope** — purpose/workloads/non-goals; placement/process/database lifecycle.
2. **Observable contracts** — relational/query semantics; schema/catalog/migration; transaction/isolation/locking; durability; resource/cancellation; public errors.
3. **Logical engine** — typed pipeline and physical binding; indexes/optimizer/statistics; compiled transactions/retry/value lifetime; sequence/identity.
4. **Physical state** — storage substrate/file layout; crash recovery; backup/restore/clone; logical import/export; maintenance/space reclamation; corruption detection/repair.
5. **Operations and extensions** — observability/CLI; SQL and other language bindings; daemon/network protocol.
6. **Cross-cutting rails** — performance/capacity; security/encryption; testing/determinism; compatibility/evolution.

### Status vocabulary

- `decided`: a high-level policy is settled; second-pass details may remain.
- `open`: a high-level policy is still required.
- `deferred`: the question is intentionally postponed until named prerequisites settle.

Status is never communicated by color alone. Every occurrence includes a word label and a distinct mark. Named sequence exposure is a deferred child decision inside the otherwise decided sequence/identity domain.

### Initial classification

- **Decided (5):** placement/process/lifecycle; transaction contract; typed pipeline; compiled transaction/retry/value lifetime; sequence/identity.
- **Open (17):** product/workloads/non-goals; relational semantics; schema/catalog/migration; durability contract; resource/cancellation; public errors; optimizer/index/statistics; storage substrate/layout; crash recovery; backup/restore/clone; maintenance/space reclamation; corruption handling; observability/CLI; performance/capacity; security/encryption; testing/determinism; compatibility/evolution.
- **Deferred (3):** logical import/export; SQL/other bindings; daemon/network protocol.

The first decision frontier is product/workload/capacity, relational semantics, durable commit guarantees, the local trust/security boundary, and compatibility horizons.

## Dependency model

The diagram shows decision precedence rather than module calls. Primary edges are:

- product/workload/capacity constrains relational semantics, durability, resource budgets, and optimizer/storage expectations;
- relational semantics constrains schema/catalog, typed pipelines, optimization, and logical interchange;
- the transaction contract constrains compiled transactions and required storage transaction capabilities;
- the durability contract constrains recovery and backup/restore;
- process/lifecycle constrains leases, physical layout, and the future network boundary;
- security constrains filesystem permissions, encryption, and future authentication;
- compatibility constrains migration, file-format evolution, and bindings;
- the substrate constrains recovery, maintenance, and corruption handling;
- testing and observability prove or expose the contracts rather than redefining them.

At rest the graph emphasizes the primary spine. Selecting a node dims unrelated nodes and highlights prerequisites, immediate consequences, and labeled edges. This prevents a 25-node graph from becoming visual spaghetti.

## Interaction model

- Status, layer, and horizon controls are toggle buttons with visible selected state.
- Search matches domain names, adopted facts, next questions, and source labels.
- Selecting an SVG node focuses and scrolls its matrix record into view.
- Selecting a matrix record highlights the matching graph node.
- The URL hash stores the selected domain ID; unknown IDs reset safely.
- A reset action clears filters and selection.
- Keyboard users can operate graph nodes with Enter or Space and see a visible focus ring.
- A live region announces the current selection and number of visible matrix records.

## Visual system

The visual direction is a utilitarian systems-drafting surface that retains the scratchpad's cool blue-green character without reproducing its dark-only presentation.

### Color

Light tokens use drafting paper `#f3f6f7`, surface `#ffffff`, ink `#17242d`, structural blue `#245f8f`, decided teal `#08765f`, open ochre `#9a5a00`, and deferred violet-slate `#6a5f7d`. Dark tokens use ground `#07141d`, surface `#0e202b`, ink `#e8f1f4`, structural blue `#65b5eb`, decided mint `#42cca4`, open amber `#f2bd62`, and deferred lavender `#b4a4cc`.

Semantic colors always accompany text and shape. The page supports explicit `data-theme` values and the unstamped system theme. The body always paints its own background.

### Type

- Display: `Avenir Next Condensed`, `Arial Narrow`, then Japanese gothic system fallbacks.
- Body: `Avenir Next`, `Hiragino Sans`, `Yu Gothic UI`, system sans-serif.
- Utility/data: `SFMono-Regular`, `Cascadia Code`, `Roboto Mono`, monospace.

No remote font or external asset is required. Headings are compact; body copy remains comfortable and table numbers use tabular figures.

### Layout

The page uses a broad drafting canvas with a readable text column inside it. The dependency figure and matrix own their horizontal overflow instead of forcing body-level scrolling. Structure comes from layer bands, edge labels, status marks, and aligned baselines—not decorative numbering or repeated rounded cards.

## Error handling

On initialization, JavaScript validates unique domain IDs, dependency targets, SVG node coverage, status values, and horizon values. A failure leaves the static shell visible, exposes a diagnostic banner, and logs the exact invariant violation. Empty filters show a recovery action rather than an empty table. Broken source links are caught by the repository verifier.

## Verification

A Node verifier reads the HTML and checks the embedded JSON, exact 5/17/3 status totals, dependency integrity, unique IDs, SVG coverage, required source links, and index/handoff integration. Browser verification checks light and dark themes, desktop and mobile overflow, filtering, search, hash selection, keyboard behavior, and console errors. The final artifact is rendered and visually inspected before completion.

## Files

- `scratchpad/vitreon-design/14-decision-atlas.html` — the living atlas.
- `scratchpad/vitreon-design/verify-decision-atlas.mjs` — dependency and integration verifier.
- `scratchpad/vitreon-design/index.html` — adds the atlas as the new entry point.
- `scratchpad/vitreon-design/HANDOFF.md` — records the atlas and the first decision frontier.

No commit is created.
