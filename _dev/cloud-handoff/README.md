# Planet Explorer · Mac handoff

The owner moved development to a new Local Codex chat. Cloud development and tests have stopped. Continue only in the Mac checkout. Keep any local work and check the branch and diff first. The original laptop pause request in the root HANDOFF.md was for an earlier session.

## Scope

Continue steps 1–3 in [the plan](../planet-explorer.md) and follow [AGENTS.md](../../AGENTS.md). The development base is `game/optimisation-first` at `34bead9c5f2e5eebdc1a4a66a8e18ac406afe318`, with Build 410. Keep main and the published website untouched. Clean up disposable test artefacts only after checking references. The historical screenshots back the site gallery.

## What is available

This separate branch contains reference work only. No game changes were merged or deployed. Fetch it with `git fetch origin game/expedition-cloud`. Inspect files using `git show FETCH_HEAD:_dev/cloud-handoff/mobile.patch` and analogous paths. No need to switch branches or overwrite local work.

- **mobile.patch** is a standalone, unverified draft against the original play.html. It includes a coarse-pointer render path, fixed pixel ceiling, simplified lighting and materials, reduced fur, thumbstick, look sensitivity, tap interaction and basic WebGL loss handling. Check for conflicts with the local implementation first. Use `git apply --check` on an exported copy before reusing it. The patch includes its own CSS.
- **expedition.js.partial** contains unfinished starter cabin and Mars scene construction, astronaut components and controls. It lacks the remainder of the factory, gameplay loop, UI styling, save migration, transactional crafting and host integration. It is not runnable. Reuse only helpful parts. **touch.css.partial** duplicates the thumb controls from the mobile patch for reference.
- The original and mobile Chromium runs were interrupted at handoff before usable results. No FPS improvement, stability, completed expedition or physical iPhone pass is verified.

## Next work

1. Reproduce iPhone Safari reloads on walking, turning, stopping and opening tasks. Compare the same route on old and new saves. Inspect cabinDisplay, cabinPass, drawFittings and coatProjection. Check the physical phone before certifying performance.
2. Preserve the PlanetExplorer_Astra_Web_01 save. Detect truly new saves before defaults, leave unreadable saves intact, defer optional furnishings and keep input responsive during multitouch, rotation and cancellation.
3. Connect cruise and survey of Mars (499) to controlled landing, third-person walking, range and aim checks, hold-to-drill, depletion, return and the existing Mars clay planter. Keep spendable clay separate from life.minerals. Commit placement once without an extra credit charge, with cancellation, reload and quota failure tests. Review motion, visuals and performance as described in the plan.
