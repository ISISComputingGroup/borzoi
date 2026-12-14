"""Static PVs for KDAECTRL."""

import logging
import time
from queue import PriorityQueue

from p4p.nt import NTEnum, NTScalar, NTTable
from p4p.server import ServerOperation, StaticProvider
from p4p.server.thread import SharedPV
from pydantic import ValidationError

from kafka_dae_control.data import Data, DetectorSpectraMapping
from kafka_dae_control.defaults import NOT_SETTABLE_PERIOD_MODES, FrameSyncSelect, PeriodMode
from kafka_dae_control.event_with_error import EventWithError
from kafka_dae_control.queue_utils import QueueItem, QueuePriority
from kafka_dae_control.worker_event_types import (
    BeginEvent,
    CancelAbortEvent,
    CurrentPeriodSetEvent,
    DetSpecMapChangeEvent,
    EndEvent,
    FrameSyncDelaySetpointEvent,
    FrameSyncSelectChangeEvent,
    NumberOfPeriodsSetEvent,
    PauseResumeEvent,
    PeriodModeSetEvent,
    VetoesUpdateEvent,
)

logger = logging.getLogger(__name__)

# Event time-of-flights must fit into an i32 number of nanoseconds
# That puts the upper limit of ToF at 2.147 seconds.
# Put the limit here at 2 seconds, to also account for an 100ms frame length.
MAX_FRAME_SYNC_DELAY_US = 2000000


class StaticPVs:
    """Static PVs for KDAECTRL."""

    def __init__(self, data: "Data", queue: PriorityQueue[QueueItem]) -> None:  # ruff:ignore[too-many-statements]
        """Set up static PVs for KDAECTRL.

        Args:
            data: the data class containing the state of the program.
            queue: the worker event queue.

        """
        self.hw_running = SharedPV(
            nt=NTScalar(display=True, form=True),
            initial={
                "value": data.running,
            },
        )
        self.frame_sync_select_rbv = SharedPV(
            nt=NTEnum(),
            initial={
                "choices": [x.name for x in FrameSyncSelect],
                "index": data.frame_sync_select_rbv,
            },
        )
        self.frame_sync_select_sp = SharedPV(
            nt=NTEnum(),
            initial={
                "choices": [x.name for x in FrameSyncSelect if x != FrameSyncSelect.UNKNOWN],
                "index": data.frame_sync_select_sp,
            },
        )
        self.begin_run_ex = SharedPV(nt=NTScalar(display=True, form=True), initial={"value": False})
        self.begin_run = SharedPV(nt=NTScalar(display=True, form=True), initial={"value": False})
        self.end = SharedPV(nt=NTScalar(display=True, form=True), initial={"value": False})
        self.pause = SharedPV(nt=NTScalar(display=True, form=True), initial={"value": False})
        self.resume = SharedPV(nt=NTScalar(display=True, form=True), initial={"value": False})
        self.abort = SharedPV(nt=NTScalar(display=True, form=True), initial={"value": False})
        self.cancel_abort = SharedPV(nt=NTScalar(display=True, form=True), initial={"value": False})
        self.run_number = SharedPV(
            nt=NTScalar("s", display=True, form=True), initial={"value": str(data.run_number)}
        )
        self.i_run_number = SharedPV(
            nt=NTScalar(display=True, form=True), initial={"value": data.run_number}
        )
        self.veto_names_array = SharedPV(
            nt=NTScalar("as", display=True, form=True),
            initial={
                "value": data.veto_names_array,
            },
        )
        self.vetoes = SharedPV(
            nt=NTScalar("al", display=True, form=True),
            initial={
                "value": data.vetoes,
                "display.units": "",
                "display.precision": 0,
            },
        )
        self.hard_vetoes_rbv = SharedPV(
            nt=NTScalar("l", display=True, form=True),
            initial={
                "value": data.hard_vetoes_rbv,
                "display.units": "",
                "display.precision": 0,
            },
        )

        self.num_periods_sp = SharedPV(
            nt=NTScalar(display=True, form=True), initial={"value": data.num_periods_sp}
        )
        self.num_periods_rbv = SharedPV(
            nt=NTScalar(display=True, form=True), initial={"value": data.num_periods_sp}
        )
        self.period_sp = SharedPV(
            nt=NTScalar(display=True, form=True), initial={"value": data.current_period_sp}
        )
        self.period_rbv = SharedPV(
            nt=NTScalar(display=True, form=True), initial={"value": data.current_period_sp}
        )
        self.period_type_rbv = SharedPV(
            nt=NTEnum(),
            initial={
                "choices": [x.name for x in PeriodMode],
                "index": data.period_mode_rbv,
            },
        )
        self.period_type_sp = SharedPV(
            nt=NTEnum(),
            initial={
                "choices": [x.name for x in PeriodMode if x not in NOT_SETTABLE_PERIOD_MODES],
                "index": data.period_mode_sp,
            },
        )
        self.detector_spectrum_mapping = SharedPV(
            nt=NTTable([("det", "i"), ("spec", "i")]),
            initial=data.detector_spectrum_mapping.model_dump(),
        )
        self.frame_sync_delay_rbv = SharedPV(
            nt=NTScalar(display=True, form=True),
            initial={
                "value": data.frame_sync_delay_rbv,
                "display.units": "us",
                "display.precision": 0,
            },
        )
        self.frame_sync_delay_sp = SharedPV(
            nt=NTScalar(display=True, form=True),
            initial={
                "value": data.frame_sync_delay_rbv,
                "display.units": "us",
                "display.precision": 0,
            },
        )

        self.run_start_gps_time = SharedPV(
            nt=NTScalar("L", display=True, form=True),
            initial={"value": data.run_start_gps_time_rbv},
        )
        self.run_end_gps_time = SharedPV(
            nt=NTScalar("L", display=True, form=True), initial={"value": data.run_end_gps_time_rbv}
        )
        self.run_start_gps_time_str = SharedPV(
            nt=NTScalar("s", display=True, form=True),
            initial={"value": data.run_start_gps_time_str_rbv},
        )
        self.run_end_gps_time_str = SharedPV(
            nt=NTScalar("s", display=True, form=True),
            initial={"value": data.run_end_gps_time_str_rbv},
        )

        self.latest_boot_time = SharedPV(
            nt=NTScalar("L", display=True, form=True), initial={"value": data.latest_boot_time}
        )

        @self.begin_run_ex.put  # pragma: no cover
        def begin_run_ex_put(pv: SharedPV, op: ServerOperation) -> None:
            value = op.value()
            logger.info("beginrunex with value %s", value)
            ev = EventWithError()
            queue.put(QueueItem(QueuePriority.HIGH, BeginEvent(value=value, done_event=ev)))
            try:
                ev.wait()
                pv.post(0, timestamp=time.time())
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to begin: {e}")

        @self.begin_run.put  # pragma: no cover
        def begin_run_put(pv: SharedPV, op: ServerOperation) -> None:
            logger.info("beginrun")
            ev = EventWithError()
            queue.put(QueueItem(QueuePriority.HIGH, BeginEvent(value=False, done_event=ev)))
            try:
                ev.wait()
                pv.post(0, timestamp=time.time())
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to begin: {e}")

        @self.end.put  # pragma: no cover
        def end_put(pv: SharedPV, op: ServerOperation) -> None:
            logger.info("end")
            ev = EventWithError()
            queue.put(QueueItem(QueuePriority.HIGH, EndEvent(value=False, done_event=ev)))
            try:
                ev.wait()
                pv.post(0, timestamp=time.time())
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to end: {e}")

        @self.abort.put
        def abort_put(pv: SharedPV, op: ServerOperation) -> None:
            logger.info("abort")
            ev = EventWithError()
            queue.put(QueueItem(QueuePriority.HIGH, EndEvent(value=True, done_event=ev)))
            try:
                ev.wait()
                pv.post(0)
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to abort: {e}")

        @self.cancel_abort.put
        def cancel_abort_put(pv: SharedPV, op: ServerOperation) -> None:
            logger.info("cancel abort")
            ev = EventWithError()
            queue.put(QueueItem(QueuePriority.HIGH, CancelAbortEvent(done_event=ev)))
            try:
                ev.wait()
                pv.post(0)
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to cancel abort: {e}")

        @self.frame_sync_select_sp.put
        def frame_sync_select_sp_put(pv: SharedPV, op: ServerOperation) -> None:
            value = op.value()
            logger.info("put with %s to frame_sync_select_sp", value)
            ev = EventWithError()
            queue.put(
                QueueItem(
                    QueuePriority.HIGH,
                    FrameSyncSelectChangeEvent(value=FrameSyncSelect[str(value)], done_event=ev),
                )
            )
            try:
                ev.wait()
                pv.post(value, timestamp=time.time())
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to set frame_sync_select_sp: {e}")

        @self.vetoes.put
        def vetoes_put(pv: SharedPV, op: ServerOperation) -> None:
            value = op.value()
            logger.info("put with %s to vetoes sp", value)
            ev = EventWithError()
            queue.put(QueueItem(QueuePriority.HIGH, VetoesUpdateEvent(value=value, done_event=ev)))
            try:
                ev.wait()
                pv.post(value, timestamp=time.time())
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to set soft_vetoes: {e}")

        @self.num_periods_sp.put
        def num_periods_sp_put(pv: SharedPV, op: ServerOperation) -> None:
            value = int(op.value())
            logger.info("put with %s to num_periods_sp", value)
            if value < 1:
                op.done(error="Max Number of Period must be greater than 0")
                return

            if value < self.period_rbv.current():
                logger.warning(
                    "num_periods_sp: %s, is less than period: %s, so setting current period to 1",
                    value,
                    self.period_rbv.current(),
                )
                evp = EventWithError()
                queue.put(
                    QueueItem(QueuePriority.HIGH, CurrentPeriodSetEvent(value=1, done_event=evp))
                )
                try:
                    evp.wait()
                    self.period_sp.post(1, timestamp=time.time())
                except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                    op.done(error=f"Failed to set period_sp: {e}")

            ev = EventWithError()
            queue.put(
                QueueItem(QueuePriority.HIGH, NumberOfPeriodsSetEvent(value=value, done_event=ev))
            )

            try:
                ev.wait()
                pv.post(value, timestamp=time.time())
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to set num_periods_sp: {e}")

        @self.period_sp.put
        def period_sp_put(pv: SharedPV, op: ServerOperation) -> None:
            value = int(op.value())
            logger.info("put with %s to period_sp", value)
            if value < 1:
                op.done(error="Period must be greater than 0")
                return
            num_of_period = int(self.num_periods_rbv.current())
            if value > num_of_period:
                op.done(
                    error=f"Period must not be greater than Max Number of Period: {num_of_period}"
                )
                return
            ev = EventWithError()
            queue.put(
                QueueItem(QueuePriority.HIGH, CurrentPeriodSetEvent(value=value, done_event=ev))
            )
            try:
                ev.wait()
                pv.post(value, timestamp=time.time())
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to set period_sp: {e}")

        @self.period_type_sp.put
        def period_type_sp_put(pv: SharedPV, op: ServerOperation) -> None:
            value = op.value()
            logger.info("put with %s to period_type_sp", value)
            period_type = self.period_type_rbv.current()

            if PeriodMode[str(value)] == PeriodMode.COMPUTER and PeriodMode[str(period_type)] in {
                PeriodMode.EXTERNAL,
                PeriodMode.LOOK_UP_TABLE,
            }:
                logger.info("Old Period Mode: %s, New Period Mode: %s", period_type, value)
                logger.info("Resetting Period to: 1")
                evp = EventWithError()
                queue.put(
                    QueueItem(QueuePriority.HIGH, CurrentPeriodSetEvent(value=1, done_event=evp))
                )
                try:
                    evp.wait()
                    self.period_sp.post(1, timestamp=time.time())
                except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                    op.done(error=f"Failed to set period_sp: {e}")

            ev = EventWithError()
            queue.put(
                QueueItem(
                    QueuePriority.HIGH,
                    PeriodModeSetEvent(value=PeriodMode[str(value)], done_event=ev),
                )
            )
            try:
                ev.wait()
                pv.post(value, timestamp=time.time())
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to set period_type_sp: {e}")

        @self.pause.put
        def pause_put(pv: SharedPV, op: ServerOperation) -> None:
            value = op.value()
            logger.info("put with %s to pause", value)
            ev = EventWithError()
            queue.put(
                QueueItem(
                    QueuePriority.HIGH,
                    PauseResumeEvent(value=True, done_event=ev),
                )
            )
            try:
                ev.wait()
                pv.post(0, timestamp=time.time())
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to pause: {e}")

        @self.resume.put
        def resume_put(pv: SharedPV, op: ServerOperation) -> None:
            value = op.value()
            logger.info("put with %s to resume", value)
            ev = EventWithError()
            queue.put(
                QueueItem(
                    QueuePriority.HIGH,
                    PauseResumeEvent(value=False, done_event=ev),
                )
            )
            try:
                ev.wait()
                pv.post(0, timestamp=time.time())
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to resume: {e}")

        @self.detector_spectrum_mapping.put
        def detector_spectrum_mapping_put(pv: SharedPV, op: ServerOperation) -> None:
            rows = op.value()
            logger.info("detector spectrum mapping put with %s", rows)
            try:
                d = DetectorSpectraMapping.model_validate(rows)
                queue.put(
                    QueueItem(
                        QueuePriority.HIGH,
                        DetSpecMapChangeEvent(value=d),
                    )
                )
                pv.post(d.model_dump())
                op.done()

            except ValidationError as e:
                msg = f"Failed to validate new detector spectrum mapping: {e}"
                logger.error(msg)
                op.done(error=msg)
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                msg = f"Failed to set detector spectrum mapping: {e}"
                logger.error(msg)
                op.done(error=msg)

        @self.frame_sync_delay_sp.put
        def frame_sync_delay_sp_put(pv: SharedPV, op: ServerOperation) -> None:
            value = int(op.value())
            logger.info("put with %s to frame_sync_delay_sp", value)
            if value < 0:
                # The hardware won't accept a negative delay number, and even if it did
                # it would be meaningless...
                logger.warning(
                    "Invalid frame_sync_delay value %s attempted; cannot delay by "
                    "a negative amount. Not setting frame_sync_delay.",
                    value,
                )
                op.done(error="frame_sync_delay must be greater or equal to 0")
                return
            elif value > MAX_FRAME_SYNC_DELAY_US:
                logger.warning(
                    "Invalid frame_sync_delay value %s attempted; may cause event times "
                    "to exceed i32 number of nanoseconds. Not setting frame_sync_delay.",
                    value,
                )
                op.done(error="frame_sync_delay must be less than or equal to 200000 us")
                return
            ev = EventWithError()
            queue.put(
                QueueItem(
                    QueuePriority.HIGH,
                    FrameSyncDelaySetpointEvent(value=value, done_event=ev),
                )
            )
            try:
                ev.wait()
                pv.post(value, timestamp=time.time())
                op.done()
            except Exception as e:  # ruff:ignore[catch-exception-or-base-exception]
                op.done(error=f"Failed to set frame sync delay: {e}")

    def update_all(self, data: Data) -> None:
        """Post updates to all PVs using the data class values.

        Args:
            data: the data class containing the state of the program.

        """
        kwargs = {
            "timestamp": time.time(),
            "severity": 0 if data.last_hardware_update_ok else 3,
            "message": "NO_ALARM" if data.last_hardware_update_ok else "COMM_ALARM",
        }

        self.run_number.post(str(data.run_number), **kwargs)
        self.i_run_number.post(data.run_number, **kwargs)
        self.hw_running.post(data.running, **kwargs)
        self.frame_sync_select_rbv.post(data.frame_sync_select_rbv.name, **kwargs)
        self.hard_vetoes_rbv.post(data.hard_vetoes_rbv, **kwargs)
        self.num_periods_rbv.post(data.num_periods_rbv, **kwargs)
        self.period_rbv.post(data.current_period_rbv, **kwargs)
        self.period_type_rbv.post(data.period_mode_rbv.name, **kwargs)
        self.frame_sync_delay_rbv.post(data.frame_sync_delay_rbv, **kwargs)
        self.run_start_gps_time.post(data.run_start_gps_time_rbv, **kwargs)
        self.run_end_gps_time.post(data.run_end_gps_time_rbv, **kwargs)
        self.run_start_gps_time_str.post(data.run_start_gps_time_str_rbv, **kwargs)
        self.run_end_gps_time_str.post(data.run_end_gps_time_str_rbv, **kwargs)
        self.latest_boot_time.post(data.latest_boot_time, **kwargs)


def static_pv_provider(
    pv_prefix: str, data: "Data", queue: PriorityQueue[QueueItem]
) -> tuple[StaticPVs, StaticProvider]:
    """Generate a static pv provider containing all the static PVs.

    This also sets up basic post hooks for observable dataclass items.

    Args:
        pv_prefix: the PV prefix.
        data: The data class containing the state of the program.
        queue: the worker event queue.

    Returns: A static pv provider containing static PVs.

    """
    static_pvs = StaticPVs(data, queue)
    static_provider = StaticProvider()
    static_provider.add(f"{pv_prefix}HWRUNNING", static_pvs.hw_running)
    static_provider.add(f"{pv_prefix}BEGINRUNEX", static_pvs.begin_run_ex)
    static_provider.add(f"{pv_prefix}BEGINRUN", static_pvs.begin_run)
    static_provider.add(f"{pv_prefix}ENDRUN", static_pvs.end)
    static_provider.add(f"{pv_prefix}PAUSERUN", static_pvs.pause)
    static_provider.add(f"{pv_prefix}RESUMERUN", static_pvs.resume)
    static_provider.add(f"{pv_prefix}ABORTRUN", static_pvs.abort)
    static_provider.add(f"{pv_prefix}RECOVERRUN", static_pvs.cancel_abort)
    static_provider.add(f"{pv_prefix}RUNNUMBER", static_pvs.run_number)
    static_provider.add(f"{pv_prefix}IRUNNUMBER", static_pvs.i_run_number)
    static_provider.add(f"{pv_prefix}DAETIMINGSOURCE", static_pvs.frame_sync_select_rbv)
    static_provider.add(f"{pv_prefix}DAETIMINGSOURCE:SP", static_pvs.frame_sync_select_sp)
    static_provider.add(f"{pv_prefix}VETO:NAMES", static_pvs.veto_names_array)
    static_provider.add(f"{pv_prefix}VETO:SP", static_pvs.vetoes)
    static_provider.add(f"{pv_prefix}VETO:HARD", static_pvs.hard_vetoes_rbv)
    static_provider.add(f"{pv_prefix}NUMPERIODS:MAX", static_pvs.num_periods_sp)
    static_provider.add(f"{pv_prefix}NUMPERIODS:SP", static_pvs.num_periods_sp)
    static_provider.add(f"{pv_prefix}NUMPERIODS", static_pvs.num_periods_rbv)
    static_provider.add(f"{pv_prefix}PERIOD", static_pvs.period_rbv)
    static_provider.add(f"{pv_prefix}PERIOD:SP", static_pvs.period_sp)
    static_provider.add(f"{pv_prefix}PERIODTYPE", static_pvs.period_type_rbv)
    static_provider.add(f"{pv_prefix}PERIODTYPE:SP", static_pvs.period_type_sp)
    static_provider.add(f"{pv_prefix}DETSPECMAP", static_pvs.detector_spectrum_mapping)
    static_provider.add(f"{pv_prefix}FRAME_SYNC_DELAY", static_pvs.frame_sync_delay_rbv)
    static_provider.add(f"{pv_prefix}FRAME_SYNC_DELAY:SP", static_pvs.frame_sync_delay_sp)
    static_provider.add(f"{pv_prefix}RUN_START_GPS_TIME", static_pvs.run_start_gps_time)
    static_provider.add(f"{pv_prefix}RUN_END_GPS_TIME", static_pvs.run_end_gps_time)
    static_provider.add(f"{pv_prefix}RUN_START_GPS_TIME_STR", static_pvs.run_start_gps_time_str)
    static_provider.add(f"{pv_prefix}RUN_END_GPS_TIME_STR", static_pvs.run_end_gps_time_str)
    static_provider.add(f"{pv_prefix}LATEST_BOOT_TIME", static_pvs.latest_boot_time)

    return static_pvs, static_provider
