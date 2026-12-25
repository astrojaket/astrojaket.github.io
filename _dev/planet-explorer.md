# Planet Explorer development plan

**First milestone — turn, stop and start a task on iPhone without a reload.** Then make the first expedition change what the player sees when they come home.

Starting point is [Build 410, Pocket worlds](https://github.com/astrojaket/astrojaket.github.io/commit/290f2b29b86767233dff8a56944ca062011f50fd). The published HTML is 51,453,580 bytes before compression. Its size affects loading. It does not measure GPU memory. The following are proposed tasks and acceptance targets. No physical iPhone result is recorded yet.

## 1. Reproduce and stabilise the cabin

- [ ] **Establish a baseline.** Serve the unmodified game locally as described in [AGENTS.md](../AGENTS.md). For a physical phone use a separate HTTPS test build. Record build, model, iOS, orientation, graphics preset and save. Keep the same route for comparisons.
- [ ] **Measure the transition.** In `cabinDisplay()`, movement can reduce render scale while stopping or opening a task restores full resolution. The cabin pass resizes several render targets. Count actual dimension changes, log drawing-buffer sizes, render passes, draw calls, textures, geometries, frame intervals and WebGL context loss. Save a small diagnostic checkpoint on state changes so an unexpected page restart leaves evidence. Distinguish a lost context from a page reload.
- [ ] **Test one change first.** Keep a fixed mobile pixel ceiling through walking, turning, idle, panels and pet close-ups. Compare with the baseline. If adaptive quality is useful, reduce quickly under load and increase only after sustained headroom. Avoid reallocating targets on each stop.
- [ ] **Reduce peak work.** Compare direct rendering with the existing multisampled, multi-target cabin pass. Skip unused reflection, bloom and depth passes at allocation time. Cap close-up fur in `coatProjection()`. Pool reusable resources, dispose of evicted ones and check counts after revisiting rooms. Stream optional assets only after measuring download, decode and first-use cost separately.
- [ ] **Recover gracefully.** On context loss pause input and simulation, preserve the last valid checkpoint and rebuild at the safe preset on restoration. Test forced loss separately from natural failures. Avoid a reload loop. Make storage failures visible.

**Repeatable route** — compare flight first. Board, walk while turning through 360°, stop, open and close a job, interact, then return to flight. Repeat with a furnished save including Miso brushing, the garden and drawer editing. Rotate the device, background Safari and return. Repeat on a fresh save using its available tasks.

**Proposed iPhone gate** — 15 minutes per save, zero unexpected reloads or context losses, no lost progress, sustained 30 fps with p95 frame interval at most 40 ms during active play. Report pauses and loading separately. Check resource counts settle after warm-up. Record failures even if average fps looks good.

## 2. Make controls and the starter cabin work together

- [ ] Re-test the earlier mobile prototype's left-thumb movement, right-thumb swipe look, sensitivity setting and tap-to-interact on Build 410. The prototype was a separate build. Support simultaneous movement and aiming, large reachable targets and safe-area insets. A swipe must never spend materials. Clear held inputs on interruption, rotation or menu entry.
- [ ] For a genuinely new save, keep the flight console, bunk, workbench, storage, window and one clearly lit empty spot for the first reward. Preview locked items with a destination and recipe from that spot. Introduce rooms, furnishings, plants and companion activities gradually.
- [ ] In `cabinAssembly()` defer optional models, textures and shaders together with their collisions, prompts and jobs. Check dependencies such as the sofa, garden and pet. Verify the player can always depart, craft and return without an unlock loop.
- [ ] Detect an absent save before applying defaults to `PlanetExplorer_Astra_Web_01`. An old save with no added rooms is still an old save. Version the migration, preserve layouts, pets, jobs, credits and discoveries, and handle unreadable data without overwriting it. Test migration twice.

## 3. Make one complete expedition on Mars

**First trip** — survey Mars, pick a landing site from orbit, descend, leave the ship, scan a clay deposit, drill it, carry the clay aboard and make the existing Mars clay planter. Place it in the window light. On the next visit the planter is still there and the deposit is visibly worked.

- [ ] **Orbit to ground.** `protect()` keeps the ship at least 1.085 body radii from the centre. Add a controlled landing state with an abort path. Hand off to local terrain coordinates with matching horizon, heading, lighting and velocity. Preserve the ship's position and a visible way back. Test abort, lift-off, return to orbit and reload at each transition.
- [ ] **Mine in the world.** Place seeded deposits with stable IDs and finite yields. Give the scanner a material readout. Require range, aim and sustained tool contact. Show a changing rock face, progress and quantity recovered. Releasing the tool stops extraction. Keep `miner()` as an arcade activity.
- [ ] **Keep the economy consistent.** Store quantities and depletion separately from the unique teaching specimens in `recoverSample()`. Save extraction and inventory together. Add a clay recipe alongside the existing 50 CR survey unlock. In `planner()` and `acquireFurniture()`, charge once on valid placement. A cancelled preview costs nothing. Test repeated taps, full storage, interrupted writes, reloads and revisits for duplication or loss.
- [ ] **Improve the astronaut.** Adapt the existing `makeExplorer()` rig for exterior use. Give it an original pressure suit, recognisable pack, reflective visor and a tool with a readable silhouette. Replace the flat-floor assumption in `placeBoots()` with ground probes. Blend planting, weight shifts, turns and two-handed drilling. Review slopes and pivots at normal speed and slow motion on the phone. Check foot slide, grip, clipping and camera occlusion.

## 4. Expand exploration and rendering within budget

- [ ] Use the same travel and surface systems for solid worlds. Stream nearby terrain tiles by distance, share terrain data with collision, use a local origin for precision and evict distant tiles under a memory budget. Test seams and repeated arrivals. Distinguish catalogue data from simulated terrain and deposits.
- [ ] Follow Mars with Europa ice for the existing ice light and Bennu carbon for the charcoal stool. Give gas giants ring, moon and orbital encounters. Extend the star chart, long-distance jumps and exotic destinations once each trip has a distinct reason to go and a useful return reward.
- [ ] Establish consistent materials, exposure and colour across the suit, terrain, ship and cabin. Start with prefiltered HDR environment lighting, physically based materials with normal and roughness maps, baked contact shadows, atmospheric depth, reflection probes and filmic tone mapping.
- [ ] Compare higher-quality contact shadows, dynamic reflections, subtle bloom, temporal anti-aliasing and optional velocity-based motion blur one at a time. Check motion for ghosts, shimmer and legibility. Keep touch motion blur off by default. Compare WebGPU and WebGL2 on the same hardware, scene, resolution and route before changing defaults.

## Milestone review

Give three independent reviewers the same build, test saves, route, captures and performance logs. Ask each to try to disprove readiness, with particular attention to performance, progression and visual quality respectively. Score each applicable area independently and attach evidence.

| Area | Evidence for a 9/10 or better |
| --- | --- |
| Stability and performance | Physical device passes the route and frame budget with stable resource use. |
| Controls and accessibility | Thumb reach, simultaneous input, cancellation and safe areas work in both orientations. |
| Progression and saves | A new player discovers the first reward unaided. Old saves and interrupted transactions pass. |
| Exploration and mining | Travel, landing, extraction, departure and revisiting are coherent and repeatable. |
| Character and rendering | Motion footage shows grounded movement, connected tool use, readable lighting and consistent materials. |

Reserve 9 for a demonstrated pass with only minor polish remaining. A crash, lost save or progression blocker fails the milestone. Missing evidence stays unverified. Record reproduction steps, fix the lowest-scoring issues and re-run the same checks on the revised build. Require 9/10 or better in every applicable area from every reviewer. Keep the individual results visible.

## References

- [Atlas exploration footage](https://x.com/PBarbaste/status/2134691680829759811) informs the scale changes, ring flight and third-person Mars traversal. Mining and crafting are gameplay additions for Planet Explorer.
- [Gogna's rendering example](https://x.com/gognaa/status/2135435633418256684) informs the lighting and material pass. Robert Parker's reply supplies the independent review target.
- [OpenAI GPT-6.3 guidance](https://developers.openai.com/api/docs/guides/prompt-guidance/) and [Codex project instructions](https://developers.openai.com/codex/guides/agents-md/) inform the project workflow.
