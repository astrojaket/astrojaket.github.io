---
published: false
---

# Planet Explorer

These instructions apply to Planet Explorer work in this website repository. Start with the requested outcome and the relevant checks in [the development plan](_dev/planet-explorer.md). The plan is a backlog, not an instruction to start every item.

## Working safely

- Check the branch, working tree and latest game build before editing. Work on a development branch. A push to `main` deploys the website. Publish only when requested.
- The playable snapshot is `assets/planet-explorer/play.html`. Search for named functions and read small ranges because the file embeds large assets. Find the editable source if available and keep changes reproducible.
- The site wrapper is `_pages/planet-explorer.html`. The newest entry in `_data/planet_explorer.json` describes the published HTML and thumbnail. Leave release history alone during development. At release, verify the final file's SHA-256, build prefix and screenshot against that entry.
- Preserve existing work and player saves. Use isolated test profiles. Check both a new game and an upgraded, furnished save when changing progression, loading or persistence.

## Game priorities

- Prioritise stable iPhone Safari play during cabin turns, stops and tasks. Measure the same route before and after each performance change. Keep a low-cost WebGL2 path and justify additional graphics costs with device results.
- Start new players with a functional, sparse cabin. Build optional furnishings when needed. Let exploration visibly change the cabin and keep existing players' unlocks, placements and collections.
- Connect flight, landing, walking, mining and crafting. Distinguish observed astronomy from procedural game content. Use original art and animation. Review movement in motion, including transitions and ground contact.

## Verification and review

- Define a reproducible acceptance check for the requested change. Investigate evidence that challenges the proposed fix. Try another approach within scope if needed and flag any change to the requested outcome before substituting it.
- From the repository root, run `python3 -m http.server 8000 --bind 127.0.0.1` and open `http://127.0.0.1:8000/assets/planet-explorer/play.html#cabin` for a local cabin check. Drop the fragment to check flight. This serves the game directly, outside Jekyll.
- For gameplay and visual milestones, use independent adversarial subagents to review the same candidate against the [review rubric](_dev/planet-explorer.md#milestone-review). Ask for reproducible failures. Fix and retest until every applicable area earns at least 9/10 from each reviewer. Record unavailable evidence as unverified. Report a genuine blocker rather than claiming a pass.
- Check the diff and report what changed, what was actually tested, the device or browser used and any remaining uncertainty. Desktop emulation cannot certify physical iPhone stability.
