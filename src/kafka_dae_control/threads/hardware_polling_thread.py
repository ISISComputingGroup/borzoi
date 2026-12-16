"""Thread for polling the hardware and sending updates to the worker thread's queue."""

import logging
import socket
import threading
from queue import PriorityQueue
from threading import RLock
from time import sleep
from typing import Never

from kafka_dae_control.comms import read
from kafka_dae_control.config import ControlConfig
from kafka_dae_control.defaults import (
    FrameSyncSelect,
    PeriodControlFlags,
    PeriodMode,
    Registers,
    RunRegister,
)
from kafka_dae_control.metrics import HARDWARE_POLL_FAILURES, HARDWARE_POLL_TIME
from kafka_dae_control.queue_utils import QueueItem, QueuePriority
from kafka_dae_control.worker_event_types import (
    HardwareUpdate,
    HardwareUpdateEvent,
    HardwareUpdateFailedEvent,
    SetIPEvent,
)

logger = logging.getLogger(__name__)


def hardware_poll_thread(
    config: ControlConfig,
    queue: PriorityQueue[QueueItem],
    sock: socket.SocketType,
    sock_lock: threading.RLock,
) -> Never:
    """Thread for polling the hardware and sending updates to the worker thread's queue.

    Args:
        config: the program's configuration
        queue: the worker thread queue to add updates to after polling hardware
        sock: the socket instance
        sock_lock: the lock to use when using the socket instance

    """
    consecutive_comms_errors = 0
    while True:
        success = poll_hardware(config, queue, sock, sock_lock)

        if success:
            consecutive_comms_errors = 0
        else:
            consecutive_comms_errors += 1
            logger.debug(
                "%s comms errors in a row while polling hardware", consecutive_comms_errors
            )

        if (
            consecutive_comms_errors > 0
            and consecutive_comms_errors % config.resend_ip_after_connection_failures == 0
        ):
            # We've failed to communicate with the board several times in a row.
            # Maybe it has been power cycled and lost IP to respond to.
            logger.error(
                "Hardware polling failed %s times in a row. "
                "Attempting to resend local IP to streaming control board to recover. "
                "If the connection does not recover, the streaming control board may be offline.",
                consecutive_comms_errors,
            )
            queue.put(QueueItem(QueuePriority.HIGH, SetIPEvent()))

        sleep(config.poll_interval_s)


def poll_hardware(  # ruff:ignore[too-many-locals]
    config: ControlConfig,
    queue: PriorityQueue[QueueItem],
    sock: socket.SocketType,
    sock_lock: RLock,
    hardware_update_queue_priority: QueuePriority = QueuePriority.LOW,
) -> bool:
    """Poll the hardware and send updates to the worker thread's queue.

    Args:
        config: the program's configuration
        queue: the worker thread queue to add updates to after polling hardware
        sock: the socket instance
        sock_lock: the lock to use when using the socket instance
        hardware_update_queue_priority: the priority to use when adding hardware update events
          to the queue

    Returns:
        True if the hardware poll was successful, False otherwise

    """

    def _read(register: str) -> int:
        logger.debug("Reading register %s", register)
        return read(
            sock, config.board_ip, address=config.register_map[register], port=config.read_port
        )

    try:
        with sock_lock, HARDWARE_POLL_TIME.time():
            running_register_readback = _read(Registers.RUNNING_REGISTER)

            frame_sync_select_raw_readback = _read(Registers.FRAME_SYNC_SEL_REGISTER)
            if frame_sync_select_raw_readback not in FrameSyncSelect:
                logger.error(
                    "Frame sync select not valid (%s), setting to unknown",
                    frame_sync_select_raw_readback,
                )
                frame_sync_select_readback = FrameSyncSelect.UNKNOWN
            else:
                frame_sync_select_readback = FrameSyncSelect(frame_sync_select_raw_readback)

            veto_control_raw_readback = _read(Registers.VETO_CONTROL_REGISTER)

            period_comp_current_readback = _read(Registers.PERIOD_COMP_CURRENT)

            period_number_limit_readback = _read(Registers.PERIOD_NUMBER_LIMIT)

            period_control_readback = _read(Registers.PERIOD_CONTROL)

            frame_sync_delay_readback = _read(Registers.FRAME_SYNC_DELAY_REGISTER)
            run_start_gps_time_msb_readback = _read(Registers.RUN_START_GPS_TIME_MSB)
            run_end_gps_time_msb_readback = _read(Registers.RUN_END_GPS_TIME_MSB)
            run_start_gps_time_lsb_readback = _read(Registers.RUN_START_GPS_TIME_LSB)
            run_end_gps_time_lsb_readback = _read(Registers.RUN_END_GPS_TIME_LSB)

            latest_boot_time_msb_rbv = _read(Registers.LATEST_BOOT_TIME_MSB_REGISTER)
            latest_boot_time_lsb_rbv = _read(Registers.LATEST_BOOT_TIME_LSB_REGISTER)

            period_mode_isolated = period_control_readback & ~int(
                PeriodControlFlags.END_RUN_AT_END_OF_PERIOD_SEQUENCE
                | PeriodControlFlags.END_RUN_AFTER_LAST_PERIOD_SEQUENCE
            )

            logger.debug("period mode isolated: %s", period_mode_isolated)

            if period_mode_isolated in PeriodMode:
                period_mode = PeriodMode(period_mode_isolated)
            else:
                logger.warning("%s is not a valid period mode", period_mode_isolated)
                period_mode = PeriodMode.UNKNOWN
        h = HardwareUpdate(
            hw_running=running_register_readback & RunRegister.STATUS_RUNNING != 0,
            frame_sync_select=FrameSyncSelect(frame_sync_select_readback),
            period_comp_current=period_comp_current_readback,
            period_number_limit=period_number_limit_readback,
            period_mode=period_mode,
            hard_vetoes=veto_control_raw_readback,
            frame_sync_delay=frame_sync_delay_readback,
            run_start_gps_time_msb=run_start_gps_time_msb_readback,
            run_end_gps_time_msb=run_end_gps_time_msb_readback,
            run_start_gps_time_lsb=run_start_gps_time_lsb_readback,
            run_end_gps_time_lsb=run_end_gps_time_lsb_readback,
            latest_boot_time_msb=latest_boot_time_msb_rbv,
            latest_boot_time_lsb=latest_boot_time_lsb_rbv,
        )
        logger.debug("Hardware update: %s", h)
        queue.put(QueueItem(hardware_update_queue_priority, HardwareUpdateEvent(h)))
        return True

    except Exception:
        HARDWARE_POLL_FAILURES.inc()
        logger.exception("Error occurred when polling hardware: ")
        queue.put(QueueItem(hardware_update_queue_priority, HardwareUpdateFailedEvent()))
        return False
