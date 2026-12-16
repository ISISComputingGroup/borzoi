"""Worker event class for the worker thread to action."""

import logging
from abc import ABC
from dataclasses import dataclass

import numpy as np
from numpy import typing as npt

from kafka_dae_control.data import DetectorSpectraMapping
from kafka_dae_control.defaults import FrameSyncSelect, PeriodMode
from kafka_dae_control.event_with_error import EventWithError

logger = logging.getLogger(__name__)


class SetIPEvent:
    """An event signalling to set the board's communication register to local IP."""


@dataclass
class DoneEvent:
    """A class containing an EventWithError instance."""

    done_event: EventWithError


@dataclass
class WorkerEventWithValue[T](ABC):
    """A worker event with a value field."""

    value: T


@dataclass
class BeginEvent(WorkerEventWithValue[bool], DoneEvent):
    """An event signalling a begin.

    Also contains a value for whether to pause when beginning.
    """


@dataclass
class EndEvent(WorkerEventWithValue[bool], DoneEvent):
    """An event signalling an end. Has a bool which is set to True for aborting."""


@dataclass
class CancelAbortEvent(DoneEvent):
    """An event signalling that the user has cancelled an abort."""


@dataclass
class FrameSyncSelectChangeEvent(WorkerEventWithValue[FrameSyncSelect], DoneEvent):
    """An event signalling a change in the frame sync select setpoint."""


@dataclass
class HardwareUpdate:
    """a dataclass which contains the updated state of the hardware."""

    hw_running: bool
    frame_sync_select: FrameSyncSelect
    hard_vetoes: int
    period_comp_current: int
    period_number_limit: int
    period_mode: PeriodMode
    frame_sync_delay: int
    run_start_gps_time_msb: int
    run_end_gps_time_msb: int
    run_start_gps_time_lsb: int
    run_end_gps_time_lsb: int
    latest_boot_time_msb: int
    latest_boot_time_lsb: int


@dataclass
class HardwareUpdateEvent(WorkerEventWithValue[HardwareUpdate]):
    """An event signalling a hardware update."""


@dataclass
class HardwareUpdateFailedEvent:
    """An event signalling a hardware update failed."""


@dataclass
class BlocksUpdateEvent(WorkerEventWithValue[list[str]]):
    """An event signalling a blocks update."""


@dataclass
class RunControlUpdateEvent(WorkerEventWithValue[bool]):
    """An event signalling a run control update. 1 is to stop collection, 0 is to resume."""


@dataclass
class VetoesUpdateEvent(WorkerEventWithValue[npt.NDArray[np.uint8]], DoneEvent):
    """An event signalling the soft vetoes have been set."""


@dataclass
class CurrentPeriodSetEvent(WorkerEventWithValue[int], DoneEvent):
    """An event signalling the current period was set by a user."""


@dataclass
class NumberOfPeriodsSetEvent(WorkerEventWithValue[int], DoneEvent):
    """An event signalling the number of periods was set by a user."""


@dataclass
class PeriodModeSetEvent(WorkerEventWithValue[PeriodMode], DoneEvent):
    """An event signalling a period mode was set by a user."""


@dataclass
class PauseResumeEvent(WorkerEventWithValue[bool], DoneEvent):
    """An event signalling a pause or resume has been requested.

    `value` here corresponds to "to pause" - 1 is to pause, 0 is to resume.
    """


@dataclass
class DetSpecMapChangeEvent(WorkerEventWithValue[DetectorSpectraMapping]):
    """An event signalling a det spec map change."""


@dataclass
class FrameSyncDelaySetpointEvent(WorkerEventWithValue[int], DoneEvent):
    """An event signalling a frame sync delay setpoint."""


WorkerEvent = (
    SetIPEvent
    | BeginEvent
    | EndEvent
    | HardwareUpdateEvent
    | HardwareUpdateFailedEvent
    | BlocksUpdateEvent
    | FrameSyncSelectChangeEvent
    | VetoesUpdateEvent
    | CurrentPeriodSetEvent
    | NumberOfPeriodsSetEvent
    | PeriodModeSetEvent
    | PauseResumeEvent
    | RunControlUpdateEvent
    | DetSpecMapChangeEvent
    | FrameSyncDelaySetpointEvent
    | CancelAbortEvent
)
