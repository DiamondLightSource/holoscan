"""
Ptychography Operators for Holoscan Pipeline

Operators:
- PtychoAccumulatorOp: fast batch accumulator (H2D + crop + position transform)
- PtychoReconstructionOp: PIE iterations on accumulated data (periodic tick)
- PtychoPublishOp: publishes reconstruction outputs
"""

import logging
import time

import numpy as np
import cupy as cp

from holoscan.core import Operator, OperatorSpec, IOSpec, ConditionType

import ptyrex.reconstruct.core.recon_processing
from ptyrex.reconstruct.core import setup
from ptyrex.core.toolbox import setPower
from ptyrex.reconstruct.iterator.PIE_cupy import (
    update_subset,
    update_subset_profiling,
    combine_subsets_stream,
    from_device,
    to_device,
)

import os
import time

# Route the PIE update through the optimized CUDA-Graph capture path by
# default. Opt out with PTYREX_CAPTURE_GRAPH=0; use PTYREX_PROFILING_UPDATE=1
# with capture disabled to run the eager optimized path.
_CAPTURE_GRAPH = bool(int(os.environ.get("PTYREX_CAPTURE_GRAPH", "1")))
if _CAPTURE_GRAPH:
    os.environ["PTYREX_CAPTURE_GRAPH"] = "1"

_USE_PROFILING_UPDATE = _CAPTURE_GRAPH or bool(
    int(os.environ.get("PTYREX_PROFILING_UPDATE", "0"))
)


def _ack_flush_and_maybe_release(scan_state, ack_key, logger):
    """Mark one ptycho flush-execution ack and release the transition barrier
    only when both ptycho acks are present in waiting_flush_exec."""
    if not scan_state:
        return

    blocked_event = scan_state.get("transition_blocked_event")
    if blocked_event is None or not blocked_event.is_set():
        return

    if scan_state.get("transition_phase", "idle") != "waiting_flush_exec":
        return

    scan_state[ack_key] = True
    logger.info(
        "Transition flush ack set: %s=True (phase=%s accum=%s recon=%s)",
        ack_key,
        scan_state.get("transition_phase", "idle"),
        scan_state.get("ptycho_accum_flushed", False),
        scan_state.get("ptycho_recon_flushed", False),
    )

    if (
        scan_state.get("ptycho_accum_flushed", False)
        and scan_state.get("ptycho_recon_flushed", False)
    ):
        blocked_event.clear()
        scan_state["transition_phase"] = "idle"
        scan_state["ptycho_accum_flushed"] = False
        scan_state["ptycho_recon_flushed"] = False
        logger.info(
            "Transition barrier released after both ptycho flush executions (phase=idle, blocked=False)"
        )


class PtychoAccumulatorOp(Operator):
    """Fast batch accumulator for ptychography.

    Receives GatherOp output, transfers images to GPU, crops, transforms
    positions to scan coordinates, and writes into pre-allocated shared
    buffers in ``ptycho_state``.
    """

    def __init__(self, fragment, *args, ptycho_state, **kwargs):
        self.ptycho_state = ptycho_state
        self.lock = ptycho_state["lock"]
        # Tracks whether any frames have been accumulated since the last flush,
        # so a redundant flush (e.g. the unconditional start-flush, R-2) is free.
        self._dirty = False
        # Deferred flush (see GatherOp): flush() sets this flag; the actual reset
        # happens at the top of the next compute(), so it never zeros the GPU
        # buffers while compute() is mid-write — race-safe even for a mid-stream
        # flush (PR2 header preemption).
        self._flush_requested = False
        # PR3 tomography: frames that straddle a projection boundary are split —
        # the head fills the current projection, the tail is carried here and
        # written into the next projection once the boundary advance (flush) has
        # reset filled_until to 0. None when there is no pending carry.
        self._carry = None
        # One-shot flag so the "recon lagging" backpressure warning fires once per
        # stall, not every 10 ms tick.
        self._lapped = False
        self.logger = logging.getLogger(kwargs.get("name", "PtychoAccumulatorOp"))
        super().__init__(fragment, *args, **kwargs)

    def setup(self, spec: OperatorSpec):
        spec.input("input").connector(
            IOSpec.ConnectorType.DOUBLE_BUFFER, capacity=128
        ).condition(ConditionType.NONE)

    def flush(self):
        """Request a FULL reset (scan start/end/preempt); performed at the top of
        the next compute() (deferred, so it never races the buffer writes)."""
        self._flush_requested = True

    def _reset_pingpong(self):
        """Reset the PR4 double-buffer ping-pong to its canonical scan-start state
        under the lock. Idempotent, so the accumulator's and recon's deferred
        flushes can both call it in any order without disagreeing."""
        nbuf = self.ptycho_state["num_buffers"]
        no_frames = self.ptycho_state["no_frames"]
        window_size = self.ptycho_state["window_size"]
        with self.lock:
            self.ptycho_state["filled_until"] = [0] * nbuf
            self.ptycho_state["write_idx"] = 0
            self.ptycho_state["read_idx"] = 0
            self.ptycho_state["buf_free"] = [i != 0 for i in range(nbuf)]
            # Defensive (recon owns these); idempotent with the recon's own reset.
            self.ptycho_state["window_start"] = [0] * nbuf
            self.ptycho_state["window_end"] = [min(window_size, no_frames)] * nbuf
            self.ptycho_state["window_iteration"] = [0] * nbuf

    def _perform_flush(self):
        """Reset fill levels + ping-pong and zero the GPU buffers. Only ever called
        from compute(), so it is single-threaded w.r.t. the buffer writes. No-ops
        when nothing has been accumulated since the last flush (free redundant
        flush)."""
        self._flush_requested = False
        scan_state = self.ptycho_state.get("scan_state") or {}
        # A full flush is a scan boundary — any carried straddle-tail is stale.
        self._carry = None
        if not self._dirty:
            _ack_flush_and_maybe_release(
                scan_state, "ptycho_accum_flushed", self.logger
            )
            return
        self._reset_pingpong()
        for b in range(self.ptycho_state["num_buffers"]):
            self.ptycho_state["raw_gpu"][b][:] = 0
            self.ptycho_state["positions_full"][b][:] = 0
            self.ptycho_state["tilts_full"][b][:] = 0
        # Clear auto-centre so the new scan re-derives its own scan centre
        # from the first batch rather than reusing the previous scan's.
        self.ptycho_state["scan_center_py"] = None
        self.ptycho_state["scan_center_px"] = None
        self._dirty = False
        self.logger.info("Flushed ptychography accumulator buffers (both)")
        _ack_flush_and_maybe_release(scan_state, "ptycho_accum_flushed", self.logger)

    def _try_flip(self):
        """PR4: move the write cursor to the next buffer for the next projection,
        iff that buffer is free (the recon has released it). Returns False when the
        other buffer is still owned by the recon (we've lapped it by a full
        projection) so the caller backpressures instead of overwriting live data."""
        nbuf = self.ptycho_state["num_buffers"]
        with self.lock:
            other = (self.ptycho_state["write_idx"] + 1) % nbuf
            if not self.ptycho_state["buf_free"][other]:
                return False
            self.ptycho_state["buf_free"][other] = False
            self.ptycho_state["write_idx"] = other
            self.ptycho_state["filled_until"][other] = 0
            self.ptycho_state["raw_gpu"][other][:] = 0
            self.ptycho_state["positions_full"][other][:] = 0 
            self.ptycho_state["tilts_full"][other][:] = 0
            # Defensive (recon owns these, reset again in _flip_read/_perform_advance).
            window_size = self.ptycho_state["window_size"]
            no_frames = self.ptycho_state["no_frames"]
            self.ptycho_state["window_start"][other] = 0
            self.ptycho_state["window_end"][other] = min(window_size, no_frames)
            self.ptycho_state["window_iteration"][other] = 0
            # Per-projection auto-centering: the first batch written into the
            # new buffer must derive a fresh center for that projection.
            self.ptycho_state["scan_center_py"] = None
            self.ptycho_state["scan_center_px"] = None
        self.logger.info("Accumulator flipped to buffer %d for next projection", other)
        return True

    def compute(self, op_input, op_output, context):
        # Perform any requested flush here — single-threaded w.r.t. the buffers.
        if self._flush_requested:
            self._perform_flush()

        scan_state = self.ptycho_state.get("scan_state") or {}
        num_projections = int(scan_state.get("num_projections", 1))
        no_frames = self.ptycho_state["no_frames"]
        w = self.ptycho_state["write_idx"]

        # PR4: the current write buffer is full. For tomography, flip to the next
        # buffer so we keep draining projection N+1 while the recon finalizes N on
        # the read buffer. If the other buffer isn't free yet (recon hasn't
        # released it — we've lapped it by a full projection), fall back to
        # backpressure so frames queue upstream rather than being dropped. Single
        # projection never flips.
        if num_projections > 1 and self.ptycho_state["filled_until"][w] >= no_frames:
            if not self._try_flip():
                if not self._lapped:         # warn once per stall, not every tick
                    self._lapped = True
                    self.logger.warning(
                        "Recon lagging: write buffer %d full but the recon still "
                        "holds the other buffer — backpressuring upstream. Both "
                        "double-buffer slots are in use; the detector is outrunning "
                        "reconstruction.", w,
                    )
                return                       # lapped → clean backpressure fallback
            self._lapped = False
            w = self.ptycho_state["write_idx"]

        # Write a carried straddle-tail into the (freshly-flipped, empty) write
        # buffer first.
        if self._carry is not None and self.ptycho_state["filled_until"][w] == 0:
            carry = self._carry
            self._carry = None
            self._accumulate(carry["images"], carry["positions"])
            w = self.ptycho_state["write_idx"]

        data = op_input.receive("input")
        if data is None:
            return

        images = np.asarray(data["images"])       # (N, H, W) numpy on host
        positions = np.asarray(data["positions"])  # (N, 4) [x, y, z, theta]
        batch_size = images.shape[0]

        filled = self.ptycho_state["filled_until"][w]
        if filled + batch_size <= no_frames:
            # Batch fits within the current projection.
            self._accumulate(images, positions)
        elif num_projections > 1:
            # Batch straddles the projection boundary — write the head to fill this
            # projection; carry the tail. Next compute sees the buffer full, flips,
            # and writes the carry into the new buffer.
            head = no_frames - filled
            self._accumulate(images[:head], positions[:head])
            self._carry = {"images": images[head:], "positions": positions[head:]}
            self.logger.info(
                "Projection boundary: wrote %d frames, carrying %d to next projection",
                head, batch_size - head,
            )
        else:
            return  # single projection, buffer full → drop batch

    def _accumulate(self, images, positions):
        """Preprocess a batch and write it into the pre-allocated buffers.

        Extracted so the projection-boundary dispatch in compute() can call it
        for a whole batch, a straddle-head, or a carried straddle-tail.
        """
        batch_size = images.shape[0]
        if batch_size == 0:
            return
        w = self.ptycho_state["write_idx"]
        filled = self.ptycho_state["filled_until"][w]
        pty_data = self.ptycho_state["pty_data"]

        # H2D + crop
        images_gpu = cp.asarray(images)[
            :,
            pty_data.crop_top : pty_data.crop_bottom,
            pty_data.crop_left : pty_data.crop_right,
        ]

        # Detector preprocessing (matches PtyREX post_process / post_process_stream)
        pty_model = self.ptycho_state["pty_model"]
        det = pty_model.detector
        threshold = det.threshold
        if threshold > 0:
            images_gpu[images_gpu <= threshold] = threshold
            images_gpu = images_gpu - threshold

        orientation = det.orientation
        if orientation == "01":
            images_gpu = images_gpu[:, :, ::-1]
        elif orientation == "10":
            images_gpu = images_gpu[:, ::-1, :]
        elif orientation == "11":
            images_gpu = images_gpu[:, ::-1, ::-1]

        if det.rot != 0:
            images_gpu = cp.rot90(images_gpu, det.rot, axes=(-2, -1))

        if pty_model.geometry.modality != "near-field":
            images_gpu = cp.fft.fftshift(images_gpu, axes=(-2, -1))

        if filled == 0:
            self.logger.info(
                "Preprocessing: threshold=%s, orientation=%r, rot=%s, "
                "modality=%r, fftshift=%s, batch_sum_before=%.1f",
                threshold, orientation, det.rot,
                pty_model.geometry.modality,
                pty_model.geometry.modality != "near-field",
                float(cp.sum(images_gpu)),
            )

        # Position transform: reorder (x,y,z,theta) -> (t,x,y,z)
        positions_txyz = positions[:, [3, 0, 1, 2]]
        pos_y, pos_x = self._transform_positions(positions_txyz)

        # Write into pre-allocated buffers (the current write buffer, PR4)
        new_end = filled + batch_size
        self.ptycho_state["raw_gpu"][w][filled:new_end] = images_gpu
        self.ptycho_state["positions_full"][w][0, 0, filled:new_end] = cp.asarray(pos_y)
        self.ptycho_state["positions_full"][w][0, 1, filled:new_end] = cp.asarray(pos_x)

        # Diagnostics on first batch
        if filled == 0:
            pty_model = self.ptycho_state["pty_model"]
            obj_h = int(pty_model.obj.sz_glo[-2])
            obj_w = int(pty_model.obj.sz_glo[-1])
            half_h = int(pty_model.probe.array_states.shape[-2]) // 2
            half_w = int(pty_model.probe.array_states.shape[-1]) // 2
            self.logger.info(
                "Object array: %d x %d, probe: %d x %d (half: %d x %d)",
                obj_h, obj_w, half_h * 2, half_w * 2, half_h, half_w,
            )
            self.logger.info(
                "First batch positions: py=[%.2f, %.2f], px=[%.2f, %.2f]",
                pos_y.min(), pos_y.max(), pos_x.min(), pos_x.max(),
            )

        # Atomically update fill counter (for the current write buffer)
        with self.lock:
            self.ptycho_state["filled_until"][w] = new_end
            self._dirty = True

        # Summary when buffer is full. Buffers are allocated at capacity (R-6),
        # so slice to the logical no_frames rather than the full buffer extent.
        if new_end >= self.ptycho_state["no_frames"]:
            no_frames = self.ptycho_state["no_frames"]
            all_py = cp.asnumpy(self.ptycho_state["positions_full"][w][0, 0, :no_frames])
            all_px = cp.asnumpy(self.ptycho_state["positions_full"][w][0, 1, :no_frames])
            pty_model = self.ptycho_state["pty_model"]
            obj_h = int(pty_model.obj.sz_glo[-2])
            obj_w = int(pty_model.obj.sz_glo[-1])
            half_h = int(pty_model.probe.array_states.shape[-2]) // 2
            half_w = int(pty_model.probe.array_states.shape[-1]) // 2
            oob = (
                (all_py < half_h) | (all_py + half_h > obj_h)
                | (all_px < half_w) | (all_px + half_w > obj_w)
            )
            self.logger.info(
                "All %d frames accumulated. "
                "py=[%.1f,%.1f], px=[%.1f,%.1f], "
                "out-of-bounds: %d/%d",
                new_end, all_py.min(), all_py.max(),
                all_px.min(), all_px.max(), oob.sum(), len(all_py),
            )

    # ------------------------------------------------------------------

    def _transform_positions(self, positions_txyz):
        """Position math matching PtyREX stream.calculate_positions.

        Computes pixel-space (pos_y, pos_x) from raw motor positions.
        On the first call, the mean of the batch is captured as the scan
        center so that positions are automatically centred in the object
        without requiring a pre-computed scan_range.

        Parameters
        ----------
        positions_txyz : ndarray (N, 4)
            Columns are [theta, x, y, z] in motor units (microns).

        Returns
        -------
        pos_y, pos_x : ndarray (N,)
            Pixel-space positions (CPU numpy).
        """
        pty_model = self.ptycho_state["pty_model"]
        pty_params = self.ptycho_state["pty_params"]

        pos_t = cp.asarray(positions_txyz[:, 0])
        pos_x = cp.asarray(positions_txyz[:, 1])
        pos_y = cp.asarray(positions_txyz[:, 2])
        pos_z = cp.asarray(positions_txyz[:, 3])

        theta = cp.mean(pos_t).item()
        angle_rad = np.pi * theta / 180.0

        # Virtual scanning plane projection (matches PtyREX streaming)
        px = pos_x * np.cos(angle_rad) + pos_z * np.sin(angle_rad)
        py = pos_y

        # Orientation correction
        orientation = pty_model.scan.orientation
        if orientation == "01":
            py = -py
        elif orientation == "10":
            px = -px
        elif orientation == "11":
            px = -px
            py = -py

        # Unit conversion to metres
        px *= 1e-6
        py *= 1e-6

        # Scale
        py *= pty_model.scan.scale[0]
        px *= pty_model.scan.scale[1]

        # Auto-centre: capture scan centre from first batch
        if self.ptycho_state["scan_center_py"] is None:
            scan_state = self.ptycho_state.get("scan_state") or {} 
            projection = int(scan_state.get("current_projection", 0))
            halfview = self.ptycho_state["N"][0]/2/2 * 1e-6 * pty_model.scan.scale[0]
            
            pyi = cp.mean(py[0:5])
            pyf = cp.mean(py[-5:-1])
            #sign = 1 if projection % 2 == 0 else -1
            sign = 1 if pyi < pyf else -1
            
            batch_size_here = py.shape[0]
            self.ptycho_state["scan_center_py"] = -0.0 #float(cp.mean(py)) + sign * halfview
            self.ptycho_state["scan_center_px"] = float(cp.mean(px)) #float(cp.mean(px[(batch_size_here//2):]))
            
            self.logger.info(
                "Auto-centring projection %d: center_py=%.6e m, center_px=%.6e m "
                "(theta=%.2f°)",
                projection,
                self.ptycho_state["scan_center_py"],
                self.ptycho_state["scan_center_px"],
                theta,
            )

        py -= self.ptycho_state["scan_center_py"]
        px -= self.ptycho_state["scan_center_px"]

        # Convert to pixel coordinates
        dx = pty_params.dx[0][0]
        px = px / dx
        py = py / dx

        # Centre in object (spatial dims are at [-2], [-1])
        py += pty_model.obj.sz_glo[-2] / 2
        px += pty_model.obj.sz_glo[-1] / 2

        return cp.asnumpy(py), cp.asnumpy(px)


# ======================================================================


class PtychoReconstructionOp(Operator):
    """Run PIE iterations over accumulated data on a periodic tick.

    Fires on a ``PeriodicCondition``, snapshots the current fill level
    from ``ptycho_state``, sets views into the shared GPU buffers, and
    runs one PIE iteration per tick.
    """

    def __init__(
        self,
        fragment,
        *args,
        ptycho_state,
        total_iterations=100,
        post_stream_iterations=10,
        housekeeping_interval=10,
        publish_interval=5,
        reset_probe=False,
        publish_folder=None,
        **kwargs,
    ):
        self.ptycho_state = ptycho_state
        self.lock = ptycho_state["lock"]
        # PR3: folder for per-projection reconstruction HDF5 files (tomography).
        self.publish_folder = publish_folder
        self.total_iterations = int(total_iterations)
        self.post_stream_iterations = int(post_stream_iterations)
        self.housekeeping_interval = int(housekeeping_interval)
        self.publish_interval = int(publish_interval)
        self.reset_probe = bool(reset_probe)
        self.current_iteration = 0
        self.all_data_arrived = False
        self.post_stream_count = 0
        self.initialized_gpu = False
        # Emitted exactly once per scan when the final iteration is reached;
        # reset on flush so the next scan/projection can signal again.
        self._completed = False
        # Deferred flush (see GatherOp/accumulator): flush() sets this flag; the
        # object/counter reset happens at the top of the next compute(), so it
        # never races the PIE object update — race-safe for a mid-stream flush.
        self._flush_requested = False
        # Pristine reconstruction state, snapshotted on first GPU init and
        # used to reset the object (and optionally the probe) on flush.
        self._obj_initial = None
        self._probe_initial = None
        self._flux_initial = None
        # Fill level of the last reset-per-refresh snapshot; 0 means none yet.
        self._last_refresh_n = 0
        self.logger = logging.getLogger(
            kwargs.get("name", "PtychoReconstructionOp")
        )
        super().__init__(fragment, *args, **kwargs)

    def setup(self, spec: OperatorSpec):
        spec.output("output").condition(ConditionType.NONE)
        # Completion signal to ControlOp (plumbing for PR2/PR3).
        spec.output("complete").condition(ConditionType.NONE)

    def flush(self):
        """Request a FULL reset (scan end/header/start); performed at the top of
        the next compute() (deferred, so it never races the PIE update)."""
        self._flush_requested = True

    def _perform_advance(self):
        """Per-projection reset: fresh object + iteration counters for the next
        projection, probe carried over (warm start). Does NOT touch the buffers —
        the read buffer was just released and the recon now reads the other one.
        Called from _flip_read (PR4) when the recon moves to the next projection's
        buffer, so it never re-completes the projection it just finished."""
        self.current_iteration = 0
        self.all_data_arrived = False
        self.post_stream_count = 0
        self._completed = False
        self._last_refresh_n = 0
        if self.initialized_gpu:
            pty_model = self.ptycho_state["pty_model"]
            pty_model.obj.array_global[:] = self._obj_initial
            pty_model.obj.array_global_old[:] = self._obj_initial
            pty_model.obj.array_global_kernel[:] = self._obj_kernel_initial
            pty_model.obj.array_global_kernel_old[:] = self._obj_kernel_initial
            if self.reset_probe:
                pty_model.probe.array_states[:] = self._probe_initial
                pty_model.source.flux = self._flux_initial
        self.logger.info("Recon advanced to next projection (object reset, probe carried)")

    def _advance_window(self, r, n_filled, no_frames):
        """Sliding-window scheduling (fair-iteration plan): bump buffer ``r``'s
        window-iteration counter once its active window is fully filled
        (``window_end <= n_filled``), and slide the window forward by
        ``window_step`` once it has received its ``window_iterations`` budget.
        No-op if the window is still waiting on data (live-preview ticks before
        that point don't count toward the advance budget)."""
        with self.lock:
            w_start = self.ptycho_state["window_start"][r]
            w_end = self.ptycho_state["window_end"][r]
            if w_end > n_filled:
                return
            self.ptycho_state["window_iteration"][r] += 1
            if self.ptycho_state["window_iteration"][r] < self.ptycho_state["window_iterations"]:
                return
            #step = self.ptycho_state["window_step"]
            window_size = self.ptycho_state["window_size"]
            window_overlap = self.ptycho_state["window_overlap"] 
            # Re-include the trailing `window_overlap` frames of the window just
            # finished, so consecutive windows share context at the boundary.
            new_start = max(w_end - window_overlap, w_start)
            # new_start = w_end # for filling the window with everything in the queue 
            #new_start = min(w_start + step, no_frames) # for keeping window always the same size
            candidate_end = min(self.ptycho_state["filled_until"][r], no_frames) # fresh snapshot, filling with everything in the queue
            #new_end = min(new_start + window_size, no_frames) # for keeping window always the same size

            if candidate_end - new_start < window_size and candidate_end < no_frames:
                self.ptycho_state["window_iteration"][r] -= 1
                return
            
            new_end = candidate_end
            self.ptycho_state["window_start"][r] = new_start
            self.ptycho_state["window_end"][r] = new_end
            self.ptycho_state["window_iteration"][r] = 0
        self.logger.info(
            "Window advanced on buffer %d: [%d, %d) -> [%d, %d)",
            r, w_start, w_end, new_start, new_end,
        )

    def _flip_read(self, scan_state):
        """PR4: finished the current read buffer — release it back to the
        accumulator, advance current_projection (the recon owns it, so the file
        save can't race a ControlOp bump), move the read cursor to the next
        buffer, and reset the object/counters for the next projection."""
        nbuf = self.ptycho_state["num_buffers"]
        with self.lock:
            r = self.ptycho_state["read_idx"]
            self.ptycho_state["buf_free"][r] = True          # accumulator may reuse it
            self.ptycho_state["raw_gpu"][r][:] = 0
            self.ptycho_state["positions_full"][r][:] = 0
            self.ptycho_state["tilts_full"][r][:] = 0
            self.ptycho_state["filled_until"][r] = 0
            self.ptycho_state["read_idx"] = (r + 1) % nbuf
        scan_state["current_projection"] = int(
            scan_state.get("current_projection", 0)
        ) + 1
        self._perform_advance()   # fresh object/counters (probe carried)

    def _perform_flush(self):
        """Reset reconstruction state for a new scan. Only ever called from
        compute(), so the object reset is single-threaded w.r.t. the PIE update.

        Resets iteration counters and the object to its initial guess. By
        default the probe (and its flux) are CARRIED OVER from the previous
        scan as a warm start, since consecutive scans usually share
        illumination. Set ``reset_probe=True`` to fully reset the probe too.
        """
        self._flush_requested = False
        scan_state = self.ptycho_state.get("scan_state") or {}
        self.current_iteration = 0
        self.all_data_arrived = False
        self.post_stream_count = 0
        self._completed = False
        self._last_refresh_n = 0
        # Reset the shared ping-pong (PR4) too, so this op immediately sees "no
        # data" and won't re-process the just-finished scan before the
        # accumulator's own (deferred) flush zeros the buffers. Idempotent with the
        # accumulator's identical reset — order-independent.
        nbuf = self.ptycho_state["num_buffers"]
        no_frames = self.ptycho_state["no_frames"]
        window_size = self.ptycho_state["window_size"]
        with self.lock:
            self.ptycho_state["filled_until"] = [0] * nbuf
            self.ptycho_state["write_idx"] = 0
            self.ptycho_state["read_idx"] = 0
            self.ptycho_state["buf_free"] = [i != 0 for i in range(nbuf)]
            # Mirrors the accumulator's own (idempotent) window-cursor reset.
            self.ptycho_state["window_start"] = [0] * nbuf
            self.ptycho_state["window_end"] = [min(window_size, no_frames)] * nbuf
            self.ptycho_state["window_iteration"] = [0] * nbuf
        if self.initialized_gpu:
            pty_model = self.ptycho_state["pty_model"]
            pty_model.obj.array_global[:] = self._obj_initial
            pty_model.obj.array_global_old[:] = self._obj_initial
            if self.reset_probe:
                # Full reset: restore initial probe + flux so iteration 0
                # recomputes flux and re-normalises the probe.
                pty_model.probe.array_states[:] = self._probe_initial
                pty_model.source.flux = self._flux_initial
            # else: leave the previous scan's probe and flux untouched.
            # flux stays >= 0, so the iter-0 re-normalisation branch in
            # compute() does not fire and the carried probe is preserved.

        if self.reset_probe:
            self.logger.info(
                "Flushed ptycho recon state (object + probe reset to initial)"
            )
        else:
            self.logger.warning(
                "Ptycho flush: object reset, but PROBE CARRIED OVER from the "
                "previous scan (warm start). If a new scan's reconstruction "
                "looks wrong, the probe may need resetting — set "
                "ptychography.reset_probe: true in the config."
            )

        _ack_flush_and_maybe_release(scan_state, "ptycho_recon_flushed", self.logger)

    # ------------------------------------------------------------------
    # Header preemption handshake (R-4)

    def _save_and_signal_complete(self, op_output):
        """Persist the in-flight partial result, then emit recon_complete.

        Called at the top of compute() when a header preemption is requested, so
        the current reconstruction is saved (finish-current-iteration → save)
        before the geometry is reconfigured. No-ops the save when the recon has
        not produced anything yet (idle / pre-first-iteration).
        """
        if self.initialized_gpu and self.current_iteration > 0:
            pty_data = self.ptycho_state["pty_data"]
            pty_model = self.ptycho_state["pty_model"]
            pty_params = self.ptycho_state["pty_params"]
            # Bring the object/probe to host and run the end-of-iteration save
            # (writes pty_out). We are reconfiguring next, so we do not push the
            # arrays back to device (no to_device).
            from_device(pty_model, pty_params)
            setup.after_iteration(pty_data, pty_model, pty_params, pty_plot=None)
            obj_2d = np.squeeze(cp.asnumpy(pty_model.obj.array_global))
            probe_2d = np.squeeze(cp.asnumpy(pty_model.probe.array_states))
            out = {
                "object_phase": np.angle(obj_2d).astype(np.float32),
                "object_amp": np.abs(obj_2d).astype(np.float32),
                "probe_phase": np.angle(probe_2d).astype(np.float32),
                "probe_amp": np.abs(probe_2d).astype(np.float32),
                "iteration": self.current_iteration,
            }
            op_output.emit(out, "output")
            self.logger.info(
                "Saved partial result before preemption (iter %d)",
                self.current_iteration,
            )
        # Signal completion → ControlOp flushes all ops for the next dataset.
        if not self._completed:
            self._completed = True
            op_output.emit("recon_complete", "complete")

    def _apply_pending_geometry(self):
        """Apply the header's staged geometry while quiesced, then clear the
        handshake. Safe because no PIE iteration is in flight (Phase 2)."""
        from ptychography_setup import configure_scan_geometry

        with self.lock:
            pending = self.ptycho_state.get("pending_geometry")
            self.ptycho_state["pending_geometry"] = None
        if pending is not None:
            try:
                configure_scan_geometry(self.ptycho_state, **pending)
                self.logger.info("Applied new scan geometry from header")
            except Exception:
                # Never let a bad reconfigure take down the pipeline; keep the
                # previous geometry and resume. (HeaderRxOp already rejects
                # over-capacity grids; this guards anything unexpected.)
                self.logger.exception(
                    "Failed to apply new scan geometry — keeping previous geometry"
                )
                self.ptycho_state["needs_gpu_reinit"] = False
        # A full geometry reconfigure subsumes any pending flush (the object is
        # rebuilt from scratch), so drop a stale deferred flush that would
        # otherwise reference the previous geometry's initial-object snapshot.
        self._flush_requested = False
        # Clear the handshake — next compute re-inits GPU for the new object.
        self.ptycho_state["quiesced"].clear()
        self.ptycho_state["preempt_requested"].clear()

    def _reset_for_new_geometry(self):
        """Re-init reconstruction state after a geometry change.

        configure_scan_geometry rebuilt the object arrays on the host, so the
        one-time GPU transfer and the pristine-object snapshot must be redone.
        """
        self.ptycho_state["needs_gpu_reinit"] = False
        self.initialized_gpu = False
        self._obj_initial = None
        self._probe_initial = None
        self._flux_initial = None
        self.current_iteration = 0
        self.all_data_arrived = False
        self.post_stream_count = 0
        self._completed = False
        self._last_refresh_n = 0
        self.logger.info("Recon reset for new scan geometry")

    def compute(self, op_input, op_output, context):
        # Header preemption handshake (R-4) takes priority over any flush so the
        # in-flight partial is saved with the object still intact.
        if self.ptycho_state["preempt_requested"].is_set():
            if not self.ptycho_state["quiesced"].is_set():
                # Phase 1: the current iteration is already finished (compute is
                # atomic). Save the partial result + signal completion, then
                # quiesce so the geometry can be re-pointed without racing a
                # live PIE view.
                self._save_and_signal_complete(op_output)
                self.ptycho_state["quiesced"].set()
                self.logger.info("Recon quiesced for header preemption")
            else:
                # Phase 2: still preempted and quiesced — apply the staged
                # geometry now (nothing is touching the buffers) and clear the
                # handshake. Next compute re-inits GPU for the new object.
                self._apply_pending_geometry()
            return

        # Perform any requested flush here — single-threaded w.r.t. the PIE update.
        if self._flush_requested:
            self._perform_flush()

        # Geometry changed while quiesced — re-init GPU state for the new object.
        if self.ptycho_state.get("needs_gpu_reinit"):
            self._reset_for_new_geometry()

        scan_state = self.ptycho_state.get("scan_state") or {}
        num_projections = int(scan_state.get("num_projections", 1))
        no_frames = self.ptycho_state["no_frames"]

        # PR4: after the FINAL projection completes we idle until the scan-end
        # flush (ControlOp flushes on recon_complete). Non-final projections reset
        # _completed in _flip_read on the same tick, so this only catches the
        # final-idle case — the recon never re-processes a finished projection.
        if self._completed:
            return

        # Snapshot fill level of the buffer we're reading (PR4 double-buffer).
        with self.lock:
            r = self.ptycho_state["read_idx"]
            n_filled = self.ptycho_state["filled_until"][r]

        if n_filled == 0:
            return

        if self.ptycho_state.get("reset_per_refresh_enabled", False):
            self._compute_reset_per_refresh(
                op_output, scan_state, r, n_filled, no_frames, num_projections
            )
            return

        # ITER_TIMING instrumentation (per-iteration timing diagnostic; INFO level,
        # ~sub-ms against a ~450ms PIE iteration)
        t_start = time.perf_counter()

        # Detect when all data has arrived
        if n_filled >= no_frames and not self.all_data_arrived:
            self.all_data_arrived = True
            self.post_stream_count = 0
            pty_model = self.ptycho_state["pty_model"]
            pty_model.scan.original = cp.copy(
                self.ptycho_state["positions_full"][r]
            )
            self.logger.info("All %d frames arrived", no_frames)

        # Check stopping condition. Windowed mode paces itself via the per-buffer
        # window schedule (no artificial pause waiting for total_iterations); it
        # is only genuinely done once the last window has advanced past
        # no_frames and all data has arrived.
        sliding_window_enabled = self.ptycho_state.get("sliding_window_enabled", False)
        if sliding_window_enabled:
            if self.ptycho_state["window_start"][r] >= no_frames and self.all_data_arrived:
                return
        elif self.current_iteration >= self.total_iterations:
            if (
                self.all_data_arrived
                and self.post_stream_count < self.post_stream_iterations
            ):
                self.post_stream_count += 1
            else:
                return

        # One-time GPU setup on first iteration
        if not self.initialized_gpu:
            self._init_gpu()
            self.initialized_gpu = True

        # Set views into accumulated buffers
        pty_data = self.ptycho_state["pty_data"]
        pty_model = self.ptycho_state["pty_model"]
        pty_params = self.ptycho_state["pty_params"]

        # Sliding-window scheduling (fair-iteration plan): slice positions/tilts/
        # raw data down to the active window's range *before* computing
        # frame_IDs. PtyREX's update_subset(_profiling) indexes raw_expanded and
        # the scan-shift buffers by loop position (0, 1, 2, ...), assuming
        # frame_IDs is contiguous from 0 — true when frame_IDs == arange(n_valid)
        # (the non-windowed case), but false for an offset window like
        # [1260, 1620). Slicing here keeps frame_IDs 0-based and contiguous so
        # that invariant holds in both modes; only the OOB filter below then
        # trims it further.
        if sliding_window_enabled:
            w_start = self.ptycho_state["window_start"][r]
            w_end = min(self.ptycho_state["window_end"][r], n_filled)
        else:
            w_start, w_end = 0, n_filled

        pty_model.scan.positions = self.ptycho_state["positions_full"][r][
            :, :, w_start:w_end
        ]
        pty_model.scan.tilts = self.ptycho_state["tilts_full"][r][
            :, :, w_start:w_end
        ]
        pty_data.raw_expanded = self.ptycho_state["raw_gpu"][r][w_start:w_end][
            cp.newaxis, :, :, :
        ]

        # Flux normalization — compute once on first iteration
        if self.current_iteration == 0:
            raw_cpu = cp.asnumpy(self.ptycho_state["raw_gpu"][r][:n_filled])
            dp = pty_data.dp
            
            if not pty_model.source.flux == -2:

                if pty_model.source.flux < 0:
                    pty_model.source.flux = float(np.sum(
                        np.sum(raw_cpu, 0)[dp == 1]
                    ) / raw_cpu.shape[0])
                    self.logger.info("Computed flux = %.2f from %d frames", pty_model.source.flux, n_filled)
            

                for trial_idx in range(pty_model.scan.tris_n):
                    pty_model.probe.array_states[:, :, :, :, trial_idx, :, :] = setPower(
                        pty_model.probe.array_states[:, :, :, :, trial_idx, :, :],
                        pty_model.source.flux,
                  )
                self.logger.info("Probe power normalized to flux")

        pty_params.current_iteration = cp.asarray(min(
            self.current_iteration, self.total_iterations - 1
        ), dtype=cp.int32)

        # Filter to positions where the probe fits within the object.
        # PtyREX uses centre convention: both paste_e_pp and cut2 subtract
        # probe_size/2 from the position to get the top-left corner.
        obj_h = int(pty_model.obj.sz_glo[-2])
        obj_w = int(pty_model.obj.sz_glo[-1])
        half_h = int(pty_model.probe.array_states.shape[-2]) // 2
        half_w = int(pty_model.probe.array_states.shape[-1]) // 2

        pos_y = pty_model.scan.positions[0, 0, :]
        pos_x = pty_model.scan.positions[0, 1, :]
        valid_mask = (
            (pos_y >= half_h) & (pos_y + half_h <= obj_h)
            & (pos_x >= half_w) & (pos_x + half_w <= obj_w)
        )

        # frame_IDs stay local to the (already window-sliced) positions/raw_expanded
        # view above — no separate window-bounds re-filter needed here.
        valid_ids = cp.where(valid_mask)[0].astype(cp.int32)
        n_window = w_end - w_start
        n_oob = n_window - int(valid_ids.size)

        if self.current_iteration == 0:
            py_min, py_max = float(cp.min(pos_y)), float(cp.max(pos_y))
            px_min, px_max = float(cp.min(pos_x)), float(cp.max(pos_x))
            self.logger.info(
                "Iter 0: %d/%d valid (object %dx%d, half-probe %dx%d), "
                "py=[%.1f,%.1f], px=[%.1f,%.1f]",
                valid_ids.size, n_window, obj_h, obj_w, half_h, half_w,
                py_min, py_max, px_min, px_max,
            )

        if n_oob > 0 and not sliding_window_enabled:
            self.logger.warning(
                "Iter %d: %d/%d positions OUT OF BOUNDS — check R config",
                self.current_iteration, n_oob, n_window,
            )

        if valid_ids.size == 0:
            self.logger.error(
                "No valid positions (0/%d in object bounds), skipping iteration",
                n_window,
            )
            pty_model.scan.positions = self.ptycho_state["positions_full"][r]
            pty_model.scan.tilts = self.ptycho_state["tilts_full"][r]
            return

        pty_params.frame_IDs = cp.asnumpy(valid_ids)
        frame_ids_cp = valid_ids

        # Run one PIE iteration
        recon_data = ptyrex.reconstruct.core.recon_processing.reconstruction_data(
            pty_data, pty_model, pty_params
        )
        if _USE_PROFILING_UPDATE:
            if self.current_iteration == 0:
                self.logger.info(
                    "PIE update: update_subset_profiling (capture=%s, fpk=%s)",
                    os.environ.get("PTYREX_CAPTURE_GRAPH", "0"),
                    int(pty_params.frames_per_kernel),
                )
            update_subset_profiling(
                pty_data, frame_ids_cp, pty_model, pty_params, recon_data
            )
        else:
            update_subset(pty_data, frame_ids_cp, pty_model, pty_params, recon_data)
        combine_subsets_stream(pty_model, pty_params, recon_data)
        t_pie = time.perf_counter()

        # Restore full (read-buffer) references after the sliced PIE view
        pty_model.scan.positions = self.ptycho_state["positions_full"][r]
        pty_model.scan.tilts = self.ptycho_state["tilts_full"][r]

        # Sliding-window advance (fair-iteration plan): bump this buffer's
        # window-iteration counter only once its window is fully filled, and
        # slide the window forward by window_step once it's had its
        # window_iterations budget.
        if sliding_window_enabled:
            self._advance_window(r, n_filled, no_frames)

        # Housekeeping (every N iterations or on last). For tomography
        # (num_projections > 1) a projection completes as soon as all its frames
        # are in — finish this in-flight iteration, then advance (plan PR3). For a
        # single projection, run to total_iterations + post_stream (as before).
        # Windowed mode uses the same "done" condition for both: every window has
        # been processed (window_start advanced past no_frames) and all data has
        # arrived — total_iterations/post_stream_iterations are informational
        # only in this mode (see plan Locked Decisions).
        if sliding_window_enabled:
            is_last = (
                self.all_data_arrived
                and self.ptycho_state["window_start"][r] >= no_frames
            )
        elif num_projections > 1:
            is_last = self.all_data_arrived
        else:
            is_last = self.current_iteration >= self.total_iterations - 1 and (
                not self.all_data_arrived
                or self.post_stream_count >= self.post_stream_iterations
            )
        if (
            self.current_iteration % self.housekeeping_interval == 0
            or is_last
        ):
            from_device(pty_model, pty_params)
            setup.after_iteration(pty_data, pty_model, pty_params, pty_plot=None)
            to_device(pty_model, pty_params, recon_data)
        t_hk = time.perf_counter()

        # Publish (every M iterations or on last)
        if self.current_iteration % self.publish_interval == 0 or is_last:
            obj_2d = np.squeeze(cp.asnumpy(pty_model.obj.array_global))
            probe_2d = np.squeeze(cp.asnumpy(pty_model.probe.array_states))
            out = {
                "object_phase": np.angle(obj_2d).astype(np.float32),
                "object_amp": np.abs(obj_2d).astype(np.float32),
                "probe_phase": np.angle(probe_2d).astype(np.float32),
                "probe_amp": np.abs(probe_2d).astype(np.float32),
                "iteration": self.current_iteration,
                "geometry": np.array([
                    scan_state.get("npoints_h", 0),
                    scan_state.get("npoints_v", 0),
                    scan_state.get("step_size_h", 0.0),
                    scan_state.get("step_size_v", 0.0),
                ], dtype=np.float32),
            }
            op_output.emit(out, "output")

        # Completion signal — emitted once, only when the scan is GENUINELY
        # complete: all frames have arrived AND the final (post-stream) iteration
        # is done. Gating on all_data_arrived is essential — without it, a low
        # total_iterations exhausts mid-stream and fires "complete" while frames
        # are still arriving, which would flush GatherOp mid-compute (race) and
        # reset the object before the full scan is reconstructed. ControlOp
        # flushes on this signal (Task 3: flush after the last iteration).
        projection_advanced = False
        if is_last and self.all_data_arrived and not self._completed:
            self._completed = True
            if num_projections > 1:
                # Tomography: save this projection using the CURRENT index, then
                # either end the scan (final) or flip to the next projection's
                # buffer. PR4: the recon owns current_projection and the read-buffer
                # flip itself — no ControlOp round-trip — so it can never save the
                # next projection under a stale index (the old race).
                self._save_projection_file()
                current_proj = int(scan_state.get("current_projection", 0))
                if current_proj >= num_projections - 1:
                    # Final projection → full scan end. ControlOp flushes on this.
                    op_output.emit("recon_complete", "complete")
                    self.logger.info(
                        "Projection %d/%d complete (final) at iteration %d",
                        current_proj, num_projections, self.current_iteration,
                    )
                    # _completed stays True → idle until the scan-end flush.
                else:
                    # Release the finished read buffer to the accumulator and move
                    # to the next projection's buffer (which the accumulator has
                    # been filling meanwhile). Resets _completed → resume next tick.
                    iter_done = self.current_iteration   # _flip_read resets it to 0
                    self._flip_read(scan_state)
                    projection_advanced = True
                    self.logger.info(
                        "Projection %d/%d complete at iteration %d — flipped read "
                        "buffer to %d for next projection",
                        current_proj, num_projections, iter_done,
                        self.ptycho_state["read_idx"],
                    )
            else:
                self._save_projection_file()
                op_output.emit("recon_complete", "complete")
                self.logger.info(
                    "Reconstruction complete at iteration %d", self.current_iteration
                )

        t_end = time.perf_counter()
        self.logger.info(
            "ITER_TIMING iter=%d n_filled=%d valid=%d total_ms=%.1f "
            "pie_ms=%.1f hk_ms=%.1f pub_ms=%.1f",
            self.current_iteration,
            n_filled,
            int(valid_ids.size),
            (t_end - t_start) * 1e3,
            (t_pie - t_start) * 1e3,
            (t_hk - t_pie) * 1e3,
            (t_end - t_hk) * 1e3,
        )

        self.logger.debug(
            "Iteration %d/%d  (filled=%d/%d)",
            self.current_iteration + 1,
            self.total_iterations,
            n_filled,
            no_frames,
        )

        if not projection_advanced:
            self.current_iteration += 1

    # ------------------------------------------------------------------
    # Reset-per-refresh strategy

    def _reset_for_refresh(self):
        """Restore the pristine object and probe so a refresh carries no history."""
        pty_model = self.ptycho_state["pty_model"]
        pty_model.obj.array_global[:] = self._obj_initial
        pty_model.obj.array_global_old[:] = self._obj_initial
        pty_model.obj.array_global_kernel[:] = self._obj_kernel_initial
        pty_model.obj.array_global_kernel_old[:] = self._obj_kernel_initial
        pty_model.probe.array_states[:] = self._probe_initial
        pty_model.source.flux = self._flux_initial

    def _normalize_probe_to_flux(self, r, n_filled):
        """Flux handling of the legacy iteration 0, with the mean done on the GPU."""
        pty_data = self.ptycho_state["pty_data"]
        pty_model = self.ptycho_state["pty_model"]
        if pty_model.source.flux == -2:
            return
        if pty_model.source.flux < 0:
            total = cp.sum(
                self.ptycho_state["raw_gpu"][r][:n_filled], axis=0, dtype=cp.float64
            )
            good = cp.asarray(pty_data.dp == 1)
            pty_model.source.flux = float(cp.sum(total[good]) / n_filled)
        for trial_idx in range(pty_model.scan.tris_n):
            pty_model.probe.array_states[:, :, :, :, trial_idx, :, :] = setPower(
                pty_model.probe.array_states[:, :, :, :, trial_idx, :, :],
                pty_model.source.flux,
            )

    def _compute_reset_per_refresh(
        self, op_output, scan_state, r, n_filled, no_frames, num_projections
    ):
        """One refresh: reset object+probe, then run PIE over frames [0, n_filled).

        A partial snapshot gets one pass; a full projection gets
        ``reset_final_passes`` consecutive passes from a single reset.
        """
        if n_filled <= self._last_refresh_n:
            return
        self._last_refresh_n = n_filled

        t_start = time.perf_counter()
        is_final = n_filled >= no_frames
        if is_final:
            self.all_data_arrived = True
        n_passes = int(self.ptycho_state["reset_final_passes"]) if is_final else 1

        if not self.initialized_gpu:
            self._init_gpu()
            self.initialized_gpu = True

        pty_data = self.ptycho_state["pty_data"]
        pty_model = self.ptycho_state["pty_model"]
        pty_params = self.ptycho_state["pty_params"]
        positions_full = self.ptycho_state["positions_full"][r]
        tilts_full = self.ptycho_state["tilts_full"][r]

        pty_model.scan.positions = positions_full[:, :, :n_filled]
        pty_model.scan.tilts = tilts_full[:, :, :n_filled]
        pty_data.raw_expanded = self.ptycho_state["raw_gpu"][r][:n_filled][
            cp.newaxis, :, :, :
        ]

        obj_h = int(pty_model.obj.sz_glo[-2])
        obj_w = int(pty_model.obj.sz_glo[-1])
        half_h = int(pty_model.probe.array_states.shape[-2]) // 2
        half_w = int(pty_model.probe.array_states.shape[-1]) // 2
        pos_y = pty_model.scan.positions[0, 0, :]
        pos_x = pty_model.scan.positions[0, 1, :]
        valid_mask = (
            (pos_y >= half_h) & (pos_y + half_h <= obj_h)
            & (pos_x >= half_w) & (pos_x + half_w <= obj_w)
        )
        valid_ids = cp.where(valid_mask)[0].astype(cp.int32)

        if valid_ids.size == 0:
            self.logger.error(
                "Refresh: no valid positions (0/%d in object bounds), skipping",
                n_filled,
            )
            pty_model.scan.positions = positions_full
            pty_model.scan.tilts = tilts_full
            return
        if valid_ids.size < n_filled:
            self.logger.warning(
                "Refresh %d: %d/%d positions OUT OF BOUNDS — check R config",
                self.current_iteration, n_filled - int(valid_ids.size), n_filled,
            )

        # scan.original must match the prefix length used for scan.positions.
        pty_model.scan.original = cp.copy(pty_model.scan.positions)
        pty_params.frame_IDs = cp.asnumpy(valid_ids)

        self._reset_for_refresh()
        self._normalize_probe_to_flux(r, n_filled)

        recon_data = None
        for pass_idx in range(n_passes):
            pty_params.current_iteration = cp.asarray(
                min(pass_idx, self.total_iterations - 1), dtype=cp.int32
            )
            recon_data = ptyrex.reconstruct.core.recon_processing.reconstruction_data(
                pty_data, pty_model, pty_params
            )
            if _USE_PROFILING_UPDATE:
                update_subset_profiling(
                    pty_data, valid_ids, pty_model, pty_params, recon_data
                )
            else:
                update_subset(pty_data, valid_ids, pty_model, pty_params, recon_data)
            combine_subsets_stream(pty_model, pty_params, recon_data)
        t_pie = time.perf_counter()

        pty_model.scan.positions = positions_full
        pty_model.scan.tilts = tilts_full

        refresh_idx = self.current_iteration
        if refresh_idx % self.housekeeping_interval == 0 or is_final:
            from_device(pty_model, pty_params)
            setup.after_iteration(pty_data, pty_model, pty_params, pty_plot=None)
            to_device(pty_model, pty_params, recon_data)
        t_hk = time.perf_counter()

        if refresh_idx % self.publish_interval == 0 or is_final:
            obj_2d = np.squeeze(cp.asnumpy(pty_model.obj.array_global))
            probe_2d = np.squeeze(cp.asnumpy(pty_model.probe.array_states))
            op_output.emit({
                "object_phase": np.angle(obj_2d).astype(np.float32),
                "object_amp": np.abs(obj_2d).astype(np.float32),
                "probe_phase": np.angle(probe_2d).astype(np.float32),
                "probe_amp": np.abs(probe_2d).astype(np.float32),
                "iteration": refresh_idx,
                "geometry": np.array([
                    scan_state.get("npoints_h", 0),
                    scan_state.get("npoints_v", 0),
                    scan_state.get("step_size_h", 0.0),
                    scan_state.get("step_size_v", 0.0),
                ], dtype=np.float32),
            }, "output")

        # Incremented before completion so _flip_read's reset to 0 persists.
        self.current_iteration += 1
        if is_final:
            self._complete_projection(op_output, scan_state, num_projections)

        t_end = time.perf_counter()
        self.logger.info(
            "REFRESH_TIMING refresh=%d n_filled=%d valid=%d passes=%d "
            "total_ms=%.1f pie_ms=%.1f hk_ms=%.1f pub_ms=%.1f",
            refresh_idx, n_filled, int(valid_ids.size), n_passes,
            (t_end - t_start) * 1e3, (t_pie - t_start) * 1e3,
            (t_hk - t_pie) * 1e3, (t_end - t_hk) * 1e3,
        )

    def _complete_projection(self, op_output, scan_state, num_projections):
        """Save the finished projection, then end the scan or flip to the next buffer."""
        self._completed = True
        self._save_projection_file()
        current_proj = int(scan_state.get("current_projection", 0))
        if num_projections > 1 and current_proj < num_projections - 1:
            self._flip_read(scan_state)
            self.logger.info(
                "Projection %d/%d complete — flipped read buffer to %d",
                current_proj, num_projections, self.ptycho_state["read_idx"],
            )
        else:
            op_output.emit("recon_complete", "complete")
            self.logger.info(
                "Reconstruction complete (projection %d/%d)",
                current_proj, num_projections,
            )

    # ------------------------------------------------------------------

    def _save_projection_file(self):
        """PR3: write this projection's reconstruction to its own HDF5 file,
        named with the shared series_id + projection index (M2 — all projections
        of a tomography scan share one series_id, so the index is mandatory)."""
        if self.publish_folder is None:
            return
        scan_state = self.ptycho_state.get("scan_state") or {}
        series_id = scan_state.get("series_id", 0) # default to 0
        proj = int(scan_state.get("current_projection", 0))
        pty_model = self.ptycho_state["pty_model"]
        obj_2d = np.squeeze(cp.asnumpy(pty_model.obj.array_global))
        probe_2d = np.squeeze(cp.asnumpy(pty_model.probe.array_states))

        timestamp = time.strftime("%Y%m%d_%H%M%S")
        pty_params = self.ptycho_state["pty_params"]
        prefix = pty_params.save_prefix
    
        import h5py
        try:
            os.makedirs(self.publish_folder, exist_ok=True)
            path = os.path.join(
                self.publish_folder, f"{prefix}_{series_id:03d}_proj{proj:03d}_{timestamp}_recon.h5"
            )
            with h5py.File(path, "w") as f:
                f.create_dataset("object_phase", data=np.angle(obj_2d).astype(np.float32))
                f.create_dataset("object_amp", data=np.abs(obj_2d).astype(np.float32))
                f.create_dataset("probe_phase", data=np.angle(probe_2d).astype(np.float32))
                f.create_dataset("probe_amp", data=np.abs(probe_2d).astype(np.float32))
                f.attrs["projection"] = proj
                f.attrs["series_id"] = str(series_id)
                f.attrs["iteration"] = int(self.current_iteration)
            self.logger.info("Saved projection recon → %s", path)
        except Exception:
            self.logger.exception("Failed to save projection recon file")

    def _init_gpu(self):
        """One-time transfer of static model data to GPU."""
        pty_data = self.ptycho_state["pty_data"]
        pty_model = self.ptycho_state["pty_model"]
        pty_params = self.ptycho_state["pty_params"]

        pty_data.to_device()
        pty_model.detector.mask = cp.asarray(pty_model.detector.mask)
        pty_params.ind_binshift = cp.asarray(pty_params.ind_binshift)
        pty_params.ind_binunshift = cp.asarray(pty_params.ind_binunshift)
        pty_model.detector.min_max = cp.asarray(pty_model.detector.min_max)
        to_device(pty_model, pty_params)

        # Snapshot the pristine reconstruction state (on-device) so a new scan
        # can reset the object back to its initial guess on flush. The probe
        # snapshot is only used when reset_probe is enabled.
        self._obj_initial = pty_model.obj.array_global.copy()
        self._obj_kernel_initial = pty_model.obj.array_global_kernel.copy()
        self._probe_initial = pty_model.probe.array_states.copy()
        self._flux_initial = pty_model.source.flux  # may be < 0 (auto)

        self.logger.info("GPU initialisation complete")


# ======================================================================


class PtychoPublishOp(Operator):
    """Publish ptychography outputs (object, probe) to the pipeline's
    publishing backend on dedicated subjects."""

    def __init__(
        self,
        fragment,
        *args,
        publish_backend=None,
        tensor2subject=None,
        **kwargs,
    ):
        self.backend = publish_backend
        self.tensor2subject = tensor2subject or {
            "object_phase": "ptycho_object_phase",
            "object_amp": "ptycho_object_amp",
            "probe_phase": "ptycho_probe_phase",
            "probe_amp": "ptycho_probe_amp",
            "geometry": "ptycho_geometry",
        }
        self.logger = logging.getLogger(
            kwargs.get("name", "PtychoPublishOp")
        )
        super().__init__(fragment, *args, **kwargs)

    def setup(self, spec: OperatorSpec):
        spec.input("input").connector(
            IOSpec.ConnectorType.DOUBLE_BUFFER, capacity=16
        ).condition(ConditionType.NONE)

    def compute(self, op_input, op_output, context):
        data = op_input.receive("input")
        if data is None:
            return

        if self.backend is None:
            self.logger.warning("No publish backend configured, skipping")
            return

        for tensor_key, subject in self.tensor2subject.items():
            if tensor_key in data:
                tensor = np.asarray(data[tensor_key])
                self.backend.publish(subject, tensor)

        iteration = data.get("iteration", "?")
        self.logger.debug("Published ptychography results at iteration %s", iteration)
