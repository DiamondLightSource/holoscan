# Plan: Reset-per-refresh reconstruction

## Goal and decisions
Add a selectable third ptychography strategy: snapshot all accumulated frames; initialize a fresh object and the original configured/geometric PtyREX probe; preserve the current first-batch/fixed centering behavior; perform one PIE pass for incomplete snapshots, or a configurable number (default 2; 1 supported) for a complete projection. Final two passes are consecutive on the same state and fixed snapshot: do not reset between them. Publish the final pass and signal completion only after a full-frame reconstruction. Preserve existing cumulative and sliding-window modes without modifying their algorithms; the new mode is opt-in and, when enabled, overrides the sliding-window flag.

## Implementation phases
1. Configuration and mode: `reset_per_refresh_enabled` (default false) and `reset_final_passes` (1 or 2, default 2). Absent/false leaves existing behavior (sliding-window flag still selects between accumulator and sliding window). `total_iterations`/`post_stream_iterations` govern legacy modes only.
2. Centering: `_transform_positions` unchanged in all modes (x = first-batch mean, y = fixed 0). Adaptive/per-batch centering deferred.
3. Refresh reset and update: each refresh restores object (global/old/kernel/kernel_old), probe and flux from the snapshots taken in `_init_gpu`, re-applies flux normalization, then runs the passes. Pass index (0, then 1) is passed as `current_iteration`.
4. Projection lifecycle: a snapshot with `n_filled < no_frames` gets one pass; `n_filled == no_frames` gets the final passes from one reset, then publish, save, and complete/flip once. A refresh only runs when `n_filled` grew since the last one.
5. GPU execution: unchanged PtyREX update path (capture or eager as already selected by env vars); not yet compared.
6. Documentation: this file and config comments.

## Implemented (first draft, not run)
- `ptychography_setup.py`: config parsing/validation, override of sliding window, `probe_start`/`object_start` warning, new `ptycho_state` keys.
- `ptychography_ops.py`: `_compute_reset_per_refresh`, `_reset_for_refresh`, `_normalize_probe_to_flux`, `_complete_projection`; one dispatch branch in `PtychoReconstructionOp.compute`; `_last_refresh_n` reset in the existing reset points.
- `config_test.yaml` / `config_prod.yaml`: keys added, disabled by default.
- Per-refresh timing logged as `REFRESH_TIMING`.

## Verification (to do; tests not run at user request)
- Mode selection/backward compatibility, config validation, unchanged centering, snapshot stability while the accumulator appends.
- Stubbed reconstruction: refresh independent of prior refresh; no duplicate pass without new frames; final 1 or 2 passes on exactly the full snapshot; last frame arriving mid-preview triggers a further final refresh; invalid positions do not falsely complete.
- Multi-projection, straddle/carry, ping-pong lag, flush, preemption, header reconfigure, completion exactly once; regression of legacy modes.
- GPU: compare a refresh against a standalone fresh run on the same prefix; compare graph vs eager.
- Integration: latency (`REFRESH_TIMING`), preview quality vs cumulative and sliding window.

## Weak points
- Latency grows with frames received; two final passes double final PIE time.
- One pass from a flat object may be crude; PtyREX iteration-indexed schedules may disable updates in early passes.
- Reset completeness (hidden state) is unverified.
- Object-bounds filtering is unchanged: out-of-bounds frames are dropped from the pass.
- GatherOp pairs images and positions by ID with independent masks; ordering mismatches not investigated.
- Sliding-window positive-overlap completion bug is untouched (sliding-window mode only).

## Implementation doubts (to discuss)
1. **Flux per refresh**: with auto flux (`< 0`), flux is recomputed on every refresh from the current snapshot (on GPU), so the probe power can drift between previews. Alternative: compute once per projection.
2. **`scan.original`**: set to a copy of the snapshot positions each refresh. Legacy used a copy of the full buffer, set once when all data arrived; only matters if position correction (`tris_shift_n > 1`) is on.
3. **Housekeeping**: `from_device` / `setup.after_iteration` / `to_device` still run every `housekeeping_interval` refreshes and on the final one; this could add latency to previews.
4. **`current_iteration` meaning**: in this mode it counts refreshes, so the published `iteration` and the saved HDF `iteration` attribute are refresh counts, not PIE passes.
5. **`probe_start`/`object_start`**: only a warning is logged if > 1; no automatic handling.
6. **Preemption**: the existing handler saves the last refresh result and emits `recon_complete`; unchanged.
7. **Zero valid positions**: the refresh is skipped with an error log and not retried until more frames arrive; if it happens on the final snapshot the projection never completes (same as legacy).
8. **`reset_probe`** is ignored in this mode (probe always reset); between projections `_perform_advance` still honors it, but the next refresh resets the probe anyway.
9. **Hidden state**: only object, probe and flux are restored; `probe.array_states_old`, exit-wave arrays, etc. are assumed to be overwritten per frame.
