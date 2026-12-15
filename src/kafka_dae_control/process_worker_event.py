"""Process worker events on the queue."""

import logging
import socket
import threading
from queue import PriorityQueue

import numpy as np
from confluent_kafka import Producer

from kafka_dae_control.comms import set_board_response_ip
from kafka_dae_control.config import ControlConfig
from kafka_dae_control.data import Data
from kafka_dae_control.event_with_error import EventWithError
from kafka_dae_control.gps_time import gps_words_to_nanoseconds_since_epoch
from kafka_dae_control.metrics import (
    UNHANDLED_WORKER_EVENT_FAILURES,
)
from kafka_dae_control.queue_utils import QueueItem
from kafka_dae_control.save_restore import save_file
from kafka_dae_control.worker_event_handlers import (
    handle_begin,
    handle_end,
    handle_frame_sync_delay_setpoint_change,
    handle_frame_sync_sp_change,
    handle_pause_or_resume,
    handle_run_control_update,
    handle_vetoes_change,
    set_current_period,
    set_num_periods,
    set_period_mode,
    set_running_state,
)
from kafka_dae_control.worker_event_types import (
    BeginEvent,
    BlocksUpdateEvent,
    CancelAbortEvent,
    CurrentPeriodSetEvent,
    DetSpecMapChangeEvent,
    EndEvent,
    FrameSyncDelaySetpointEvent,
    FrameSyncSelectChangeEvent,
    HardwareUpdate,
    HardwareUpdateEvent,
    HardwareUpdateFailedEvent,
    NumberOfPeriodsSetEvent,
    PauseResumeEvent,
    PeriodModeSetEvent,
    RunControlUpdateEvent,
    SetIPEvent,
    VetoesUpdateEvent,
    WorkerEvent,
)

logger = logging.getLogger(__name__)


def process_worker_event(  # ruff:ignore[too-many-positional-arguments, too-many-statements, too-many-arguments, too-many-branches]
    queue: PriorityQueue[QueueItem],
    worker_event: WorkerEvent,
    config: ControlConfig,
    data: Data,
    producer: Producer,
    sock: socket.SocketType,
    sock_lock: threading.RLock,
) -> None:
    """Process a worker event.

    This is the only part of the program which can mutate the data class.
    It is responsible for filtering the type of worker event and acting on it accordingly.

    Args:
        queue: the worker event queue which may be added to
        worker_event: the worker event to process
        config: the program's configuration options
        data: the data class containing the program's state
        producer: the Kafka producer
        sock: the socket instance
        sock_lock: the lock to use when using the socket instance

    """
    logger.debug("Processing worker event: %s", worker_event)
    try:
        match worker_event:
            case HardwareUpdateEvent(value=value):
                # Check if there is a reboot of the hardware and if needed, reset
                # h/w with the values stored in the save file
                with sock_lock:
                    reset = check_reboot_resend_settings(
                        config, data, producer, sock, sock_lock, value
                    )
                if not reset:
                    data.running = value.hw_running
                    data.frame_sync_select_rbv = value.frame_sync_select
                    data.hard_vetoes_rbv = value.hard_vetoes
                    data.num_periods_rbv = value.period_number_limit
                    data.current_period_rbv = value.period_comp_current + 1
                    data.period_mode_rbv = value.period_mode
                    data.frame_sync_delay_rbv = value.frame_sync_delay
                    data.last_hardware_update_ok = True
                    data.run_start_gps_time_rbv = gps_words_to_nanoseconds_since_epoch(
                        value.run_start_gps_time_msb, value.run_start_gps_time_lsb
                    )
                    data.run_end_gps_time_rbv = gps_words_to_nanoseconds_since_epoch(
                        value.run_end_gps_time_msb, value.run_end_gps_time_lsb
                    )

            case HardwareUpdateFailedEvent():
                data.last_hardware_update_ok = False
            case BlocksUpdateEvent(value):
                data.blocks = value
            case BeginEvent(value=value, done_event=done_event):
                handle_begin(config, data, producer, sock, sock_lock, done_event, queue, value)
            case EndEvent(value=value, done_event=done_event):
                handle_end(config, data, producer, sock, sock_lock, done_event, queue, abort=value)
            case FrameSyncSelectChangeEvent(value=value, done_event=done_event):
                handle_frame_sync_sp_change(value, config, data, sock, sock_lock, done_event)
            case SetIPEvent():
                set_board_response_ip(config, sock, sock_lock)
            case VetoesUpdateEvent(value=value, done_event=done_event):
                handle_vetoes_change(
                    value=value,
                    config=config,
                    data=data,
                    producer=producer,
                    sock=sock,
                    sock_lock=sock_lock,
                    done_event=done_event,
                )
            case NumberOfPeriodsSetEvent(value=value, done_event=done_event):
                set_num_periods(value, config, data, sock, sock_lock, done_event)
            case CurrentPeriodSetEvent(value=value, done_event=done_event):
                set_current_period(value, config, data, sock, sock_lock, done_event)
            case PeriodModeSetEvent(value=value, done_event=done_event):
                set_period_mode(value, config, data, sock, sock_lock, done_event)
            case PauseResumeEvent(value=value, done_event=done_event):
                handle_pause_or_resume(value, config, data, sock, sock_lock, done_event)
            case RunControlUpdateEvent(value=value):
                handle_run_control_update(value, config, sock, sock_lock)
            case DetSpecMapChangeEvent(value=value):
                data.detector_spectrum_mapping = value
                save_file(data, state_file=config.state_file)
            case FrameSyncDelaySetpointEvent(value=value, done_event=done_event):
                handle_frame_sync_delay_setpoint_change(
                    value, config, data, sock, sock_lock, done_event
                )
            case CancelAbortEvent(done_event=done_event):
                handle_begin(
                    config, data, producer, sock, sock_lock, done_event, queue, False, True
                )
            case _:
                logger.error("Unknown event type: %s", worker_event)
    except Exception:
        UNHANDLED_WORKER_EVENT_FAILURES.inc()
        logger.exception("Unhandled exception in handler thread: ")


def check_reboot_resend_settings(  # ruff:ignore[too-many-positional-arguments, too-many-arguments]
    config: ControlConfig,
    data: Data,
    producer: Producer,
    sock: socket.SocketType,
    sock_lock: threading.RLock,
    value: HardwareUpdate,
) -> bool:
    """Reset config values in case of hardware update event.

    This checks whether the h/w booted and then resets the saved values back onto the hardware.

    Args:
        config: the program's configuration options
        data: the data class containing the program's state
        producer: the Kafka producer
        sock: the socket instance
        sock_lock: the lock to use when using the socket instance
        value: the hardware update event

    """
    hardware_boot_time = gps_words_to_nanoseconds_since_epoch(
        value.latest_boot_time_msb, value.latest_boot_time_lsb
    )
    logger.debug(
        "Hardware Boot Time: %s, Data File Boot Time: %s",
        hardware_boot_time,
        data.latest_boot_time,
    )
    reset = False
    if data.latest_boot_time != 0 and (
        hardware_boot_time == 0 or (hardware_boot_time not in {0, data.latest_boot_time})
    ):
        reset = True
        logger.debug("Hardware reset required")
        if data.latest_boot_time > hardware_boot_time:
            logger.warning("Boot time seems to have gone backwards. Restoring from saved values.")

        set_period_mode(
            data.period_mode_rbv,
            config,
            data,
            sock,
            sock_lock,
            done_event=EventWithError(),
        )
        set_num_periods(
            data.num_periods_rbv,
            config,
            data,
            sock,
            sock_lock,
            done_event=EventWithError(),
        )
        set_current_period(
            data.current_period_rbv,
            config,
            data,
            sock,
            sock_lock,
            done_event=EventWithError(),
        )
        handle_frame_sync_sp_change(
            data.frame_sync_select_rbv,
            config,
            data,
            sock,
            sock_lock,
            done_event=EventWithError(),
        )
        handle_frame_sync_delay_setpoint_change(
            data.frame_sync_delay_rbv,
            config,
            data,
            sock,
            sock_lock,
            done_event=EventWithError(),
        )
        handle_vetoes_change(
            np.asarray(data.vetoes, dtype=np.uint8),
            config=config,
            data=data,
            producer=producer,
            sock=sock,
            sock_lock=sock_lock,
            done_event=EventWithError(),
        )
        if data.running:
            set_running_state(
                config=config,
                sock=sock,
                sock_lock=sock_lock,
                done_event=EventWithError(),
            )

    if 0 < hardware_boot_time != data.latest_boot_time:
        data.latest_boot_time = hardware_boot_time
        save_file(data, state_file=config.state_file)
    return reset
