"""Main loop of the running IOC."""

import logging
import pprint
import socket
import threading
from functools import partial
from queue import PriorityQueue

import numpy as np
from confluent_kafka import Producer
from p4p.server import Server
from prometheus_client import start_http_server

from kafka_dae_control.config import ControlConfig
from kafka_dae_control.emulator import start_emulator
from kafka_dae_control.event_with_error import EventWithError
from kafka_dae_control.metrics import (
    DETSPECMAP_MAX_SPECTRA,
    DETSPECMAP_NUM_ENTRIES,
    HARDWARE_COMMS_OK,
    HWSTATUS_CURRENT_PERIOD,
    HWSTATUS_FRAME_SYNC_DELAY,
    HWSTATUS_FRAME_SYNC_SOURCE,
    HWSTATUS_NUM_PERIODS,
    HWSTATUS_RUNNING,
    QUEUE_DEPTH,
    RUN_NUMBER,
    WORKER_BUSY,
    WORKER_BUSY_DURATION,
)
from kafka_dae_control.process_worker_event import process_worker_event
from kafka_dae_control.pvs.camonitor_callbacks import run_control_update_callback, update_blocks
from kafka_dae_control.pvs.static_pvs import static_pv_provider
from kafka_dae_control.queue_utils import QueueItem, QueuePriority
from kafka_dae_control.save_restore import load_data
from kafka_dae_control.threads.hardware_polling_thread import hardware_poll_thread
from kafka_dae_control.threads.update_pvs_thread import update_pvs_thread
from kafka_dae_control.worker_event_types import SetIPEvent, VetoesUpdateEvent

# needed for p4p and pyepics to work together
try:
    import epicscorelibs.path.pyepics  # ruff:ignore[unused-import]
except ImportError:  # pragma: no cover
    pass

from epics import camonitor

logger = logging.getLogger(__name__)


def serve(config: ControlConfig) -> None:
    """Read the streaming control board parameters while the IOC is running.

    Args:
        config: Configuration options.

    Returns: None

    """
    if config.simulation:
        logger.warning("Running in simulation mode. This will not talk to hardware.")
        if config.read_port != config.write_port:
            raise RuntimeError(
                "Read (%s) and write(%s) ports mismatch "
                "- they should be the same in simulation mode",
                config.read_port,
                config.write_port,
            )
        threading.Thread(
            target=start_emulator, args=(config,), daemon=True, name="Emulator"
        ).start()

    start_http_server(config.metrics_port)

    logger.debug("Config mapping: %s", pprint.pformat(config.register_map))
    queue: PriorityQueue[QueueItem] = PriorityQueue(maxsize=0)
    QUEUE_DEPTH.set_function(queue.qsize)
    queue.put(QueueItem(QueuePriority.HIGH, SetIPEvent()))

    data = load_data(config.state_file)

    HWSTATUS_RUNNING.set_function(lambda: 1 if data.running else 0)
    HWSTATUS_FRAME_SYNC_SOURCE.set_function(lambda: data.frame_sync_select_rbv)
    HWSTATUS_NUM_PERIODS.set_function(lambda: data.num_periods_rbv)
    HWSTATUS_CURRENT_PERIOD.set_function(lambda: data.current_period_rbv)
    HWSTATUS_FRAME_SYNC_DELAY.set_function(lambda: data.frame_sync_delay_rbv)
    HARDWARE_COMMS_OK.set_function(lambda: 1 if data.last_hardware_update_ok else 0)
    RUN_NUMBER.set_function(lambda: data.run_number)
    DETSPECMAP_MAX_SPECTRA.set_function(lambda: data.detector_spectrum_mapping.n_spectra)
    DETSPECMAP_NUM_ENTRIES.set_function(lambda: len(data.detector_spectrum_mapping.detector_ids))

    # put veto update event on the queue immediately so that vc00 is emitted
    # for downstream consumers even if vetoes don't change
    queue.put(
        QueueItem(
            QueuePriority.HIGH,
            VetoesUpdateEvent(
                value=np.asarray(data.vetoes, dtype=np.uint8), done_event=EventWithError()
            ),
        )
    )

    static_pvs, static_provider = static_pv_provider(config.pv_prefix, data, queue)

    server = Server(providers=[static_provider])
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock_lock = threading.RLock()

    # Start the hardware polling thread
    threading.Thread(
        target=hardware_poll_thread,
        args=(config, queue, sock, sock_lock),
        daemon=True,
        name="HardwarePoll",
    ).start()

    # Start the PV posts thread
    threading.Thread(
        target=update_pvs_thread, args=(static_pvs, data, config), daemon=True, name="UpdatePVs"
    ).start()
    producer = Producer(config.kafka_producer)

    # Start the camonitor thread. Note that the thread name is "Dummy-1"
    camonitor(
        config.blocks_pv,
        callback=partial(update_blocks, queue, config.pv_prefix),
    )

    # Start camonitor thread for run control
    camonitor(config.run_control_in_range_pv, callback=partial(run_control_update_callback, queue))

    # Start the p4p thread pool.
    with server:
        while True:
            # This is the main worker thread.
            event = queue.get(block=True)
            with (
                WORKER_BUSY.labels(event_type=event.item.__class__.__name__).track_inprogress(),
                WORKER_BUSY_DURATION.time(),
            ):
                process_worker_event(queue, event.item, config, data, producer, sock, sock_lock)
