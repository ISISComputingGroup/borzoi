# pyright: ignore
from queue import PriorityQueue
from unittest.mock import MagicMock, Mock, patch

import numpy as np
import pytest

from kafka_dae_control.config import ControlConfig
from kafka_dae_control.data import Data, DetectorSpectraMapping
from kafka_dae_control.defaults import NUM_VETOES, FrameSyncSelect, PeriodMode
from kafka_dae_control.gps_time import gps_words_to_nanoseconds_since_epoch
from kafka_dae_control.process_worker_event import process_worker_event
from kafka_dae_control.queue_utils import QueueItem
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
)


@pytest.mark.parametrize(
    ("event", "value", "data_var"),
    [
        (BlocksUpdateEvent, ["ABLOCK"], "blocks"),
    ],
)
def test_process_worker_event_with_basic_value_update(
    event: type[BlocksUpdateEvent],
    value: str | list[str],
    data_var: str,
    data: Data,
    conf: ControlConfig,
):

    process_worker_event(
        PriorityQueue[QueueItem](),
        event(value),  # pyright: ignore[reportArgumentType]
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )

    assert getattr(data, data_var) == value


@patch("kafka_dae_control.process_worker_event.handle_begin")
def test_process_begin_calls_handle_begin(mock_handle_begin: Mock, conf: ControlConfig, data: Data):
    process_worker_event(
        PriorityQueue[QueueItem](),
        BeginEvent(value=True, done_event=Mock()),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_handle_begin.called


@patch("kafka_dae_control.process_worker_event.handle_end")
def test_process_end_calls_handle_end(mock_handle_end: Mock, conf: ControlConfig, data: Data):
    process_worker_event(
        PriorityQueue[QueueItem](),
        EndEvent(value=False, done_event=Mock()),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_handle_end.called


@patch("kafka_dae_control.process_worker_event.handle_end")
def test_process_abort_calls_handle_end(mock_handle_end: Mock, conf: ControlConfig, data: Data):
    process_worker_event(
        PriorityQueue[QueueItem](),
        EndEvent(value=True, done_event=Mock()),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_handle_end.called


@patch("kafka_dae_control.process_worker_event.handle_begin")
def test_process_cancel_abort_calls_begin(mock_handle_end: Mock, conf: ControlConfig, data: Data):
    process_worker_event(
        PriorityQueue[QueueItem](),
        CancelAbortEvent(done_event=Mock()),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_handle_end.called


@patch("kafka_dae_control.process_worker_event.handle_frame_sync_delay_setpoint_change")
def test_process_frame_sync_delay_sp_calls_handle_frame_sync_delay_sp_change(
    mock_handle_frame_sync_delay_setpoint_change: Mock, conf: ControlConfig, data: Data
):
    process_worker_event(
        PriorityQueue[QueueItem](),
        FrameSyncDelaySetpointEvent(Mock(), 123456),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_handle_frame_sync_delay_setpoint_change.called


@patch("kafka_dae_control.process_worker_event.set_board_response_ip")
def test_process_set_ip_calls_set_board_response_ip(
    mock_set_board_response_ip: Mock, conf: ControlConfig, data: Data
):
    process_worker_event(
        PriorityQueue[QueueItem](), SetIPEvent(), conf, data, Mock(), Mock(), Mock()
    )
    assert mock_set_board_response_ip.called


def test_unknown_value_logs(conf: ControlConfig, data: Data, caplog: pytest.LogCaptureFixture):
    process_worker_event(PriorityQueue[QueueItem](), "blah", conf, data, Mock(), Mock(), Mock())  # pyright: ignore[reportArgumentType]
    assert "Unknown event type: blah" in caplog.text


@patch("kafka_dae_control.process_worker_event.set_board_response_ip", side_effect=IOError)
def test_exception_thrown_in_handler_logs(
    m: Mock, conf: ControlConfig, data: Data, caplog: pytest.LogCaptureFixture
):
    process_worker_event(
        PriorityQueue[QueueItem](), SetIPEvent(), conf, data, Mock(), Mock(), Mock()
    )
    assert "Unhandled exception in handler thread:" in caplog.text


def test_hardware_update_event_sets_data(conf: ControlConfig, data: Data):
    data.running = False
    data.last_hardware_update_ok = False
    data.num_periods_rbv = 11
    data.latest_boot_time = gps_words_to_nanoseconds_since_epoch(1001100110011001, 1001100010010000)

    process_worker_event(
        PriorityQueue[QueueItem](),
        HardwareUpdateEvent(
            value=HardwareUpdate(
                hw_running=True,
                frame_sync_select=FrameSyncSelect.INTERNAL_TEST_CLOCK,
                hard_vetoes=0b10001,
                period_comp_current=12,
                period_number_limit=13,
                period_mode=PeriodMode.COMPUTER,
                frame_sync_delay=123456,
                run_start_gps_time_msb=(24 << 24) | (60 << 15) | (2 << 10) | (0 << 4) | 0,
                run_end_gps_time_msb=(24 << 24) | (60 << 15) | (0 << 10) | (0 << 4) | 0,
                run_start_gps_time_lsb=0,
                run_end_gps_time_lsb=0,
                latest_boot_time_msb=1001100110011001,
                latest_boot_time_lsb=1001100010010000,
            )
        ),
        conf,
        data,
        Mock(),
        Mock(),
        MagicMock(),
    )
    assert data.running
    assert data.frame_sync_select_rbv == FrameSyncSelect.INTERNAL_TEST_CLOCK
    assert data.hard_vetoes_rbv == 0b10001
    assert data.period_mode_rbv == PeriodMode.COMPUTER
    assert data.current_period_rbv == 13
    assert data.num_periods_rbv == 13
    assert data.frame_sync_delay_rbv == 123456
    assert data.last_hardware_update_ok
    assert data.run_start_gps_time_rbv
    assert data.run_end_gps_time_rbv
    assert data.run_start_gps_time_str_rbv != "N/A"
    assert data.run_end_gps_time_str_rbv != "N/A"


def test_failed_hardware_update_event_sets_data(conf: ControlConfig, data: Data):
    data.last_hardware_update_ok = True
    process_worker_event(
        PriorityQueue[QueueItem](),
        HardwareUpdateFailedEvent(),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert not data.last_hardware_update_ok


@patch("kafka_dae_control.process_worker_event.set_num_periods")
def test_set_number_periods_event_calls_set_num_periods(
    mock_set_num_periods: Mock,
    conf: ControlConfig,
    data: Data,
):
    process_worker_event(
        PriorityQueue[QueueItem](),
        NumberOfPeriodsSetEvent(value=15, done_event=Mock()),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_set_num_periods.called
    assert mock_set_num_periods.call_args[0][0] == 15


@patch("kafka_dae_control.process_worker_event.set_current_period")
def test_set_current_period_event_calls_set_current_period(
    mock_set_current_period: Mock,
    conf: ControlConfig,
    data: Data,
):
    process_worker_event(
        PriorityQueue[QueueItem](),
        CurrentPeriodSetEvent(value=16, done_event=Mock()),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_set_current_period.called
    assert mock_set_current_period.call_args[0][0] == 16


@patch("kafka_dae_control.process_worker_event.set_period_mode")
def test_set_period_mode_sets_calls_set_period_mode(
    mock_set_period_mode: Mock, conf: ControlConfig, data: Data
):
    process_worker_event(
        PriorityQueue[QueueItem](),
        PeriodModeSetEvent(value=PeriodMode.LOOK_UP_TABLE, done_event=Mock()),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_set_period_mode.called
    assert mock_set_period_mode.call_args[0][0] == PeriodMode.LOOK_UP_TABLE


@patch("kafka_dae_control.process_worker_event.handle_frame_sync_sp_change")
def test_frame_sync_select_change_calls_handle_frame_sync_sp_change(
    mock_handle_frame_sync_sp_change: Mock,
    conf: ControlConfig,
    data: Data,
):
    process_worker_event(
        PriorityQueue[QueueItem](),
        FrameSyncSelectChangeEvent(value=FrameSyncSelect.INTERNAL_TEST_CLOCK, done_event=Mock()),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_handle_frame_sync_sp_change.called
    assert mock_handle_frame_sync_sp_change.call_args[0][0] == FrameSyncSelect.INTERNAL_TEST_CLOCK


@patch("kafka_dae_control.process_worker_event.handle_vetoes_change")
def test_soft_vetoes_change_calls_handle_soft_vetoes_change(
    mock_handle_vetoes_change: Mock, conf: ControlConfig, data: Data
):
    process_worker_event(
        PriorityQueue[QueueItem](),
        VetoesUpdateEvent(value=np.zeros(NUM_VETOES, dtype=np.uint8), done_event=Mock()),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_handle_vetoes_change.called


@patch("kafka_dae_control.process_worker_event.handle_run_control_update")
def test_run_control_change_calls_handle_run_control_update(
    mock_handle_run_control_update: Mock, conf: ControlConfig, data: Data
):
    process_worker_event(
        PriorityQueue[QueueItem](),
        RunControlUpdateEvent(value=False),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_handle_run_control_update.called


@patch("kafka_dae_control.process_worker_event.handle_pause_or_resume")
def test_pause_resume_calls_handle_pause_or_resume(
    mock_handle_pause_or_resume: Mock, conf: ControlConfig, data: Data
):
    process_worker_event(
        PriorityQueue[QueueItem](),
        PauseResumeEvent(value=False, done_event=Mock()),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_handle_pause_or_resume.called


@patch("kafka_dae_control.process_worker_event.save_file")
def test_handle_det_spec_mapping_change_sets_data_then_saves_file(
    mock_save_file: Mock, conf: ControlConfig, data: Data
):
    expected = [
        {"det": 101, "spec": 1},
        {"det": 102, "spec": 2},
    ]
    process_worker_event(
        PriorityQueue[QueueItem](),
        DetSpecMapChangeEvent(value=DetectorSpectraMapping.model_validate(expected)),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert mock_save_file.called
    assert data.detector_spectrum_mapping.model_dump() == expected


def test_hardware_reboot_resets_data_when_ahead(conf: ControlConfig, data: Data):
    data.running = False
    data.last_hardware_update_ok = False
    data.num_periods_rbv = 11
    data.latest_boot_time = 1001100110011001

    process_worker_event(
        PriorityQueue[QueueItem](),
        HardwareUpdateEvent(
            value=HardwareUpdate(
                hw_running=True,
                frame_sync_select=FrameSyncSelect.INTERNAL_TEST_CLOCK,
                hard_vetoes=0b10001,
                period_comp_current=12,
                period_number_limit=13,
                period_mode=PeriodMode.COMPUTER,
                frame_sync_delay=123456,
                latest_boot_time_msb=1001100010010000,
                latest_boot_time_lsb=1001100010010000,
                run_start_gps_time_msb=(24 << 24) | (60 << 15) | (2 << 10) | (0 << 4) | 0,
                run_end_gps_time_msb=(24 << 24) | (60 << 15) | (0 << 10) | (0 << 4) | 0,
                run_start_gps_time_lsb=0,
                run_end_gps_time_lsb=0,
            )
        ),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert not data.running
    assert data.num_periods_rbv == 11


def test_hardware_reboot_resets_data_when_behind(conf: ControlConfig, data: Data):
    data.running = False
    data.last_hardware_update_ok = False
    data.num_periods_rbv = 11
    data.latest_boot_time = 1001100110011

    process_worker_event(
        PriorityQueue[QueueItem](),
        HardwareUpdateEvent(
            value=HardwareUpdate(
                hw_running=True,
                frame_sync_select=FrameSyncSelect.INTERNAL_TEST_CLOCK,
                hard_vetoes=0b10001,
                period_comp_current=12,
                period_number_limit=13,
                period_mode=PeriodMode.COMPUTER,
                frame_sync_delay=123456,
                latest_boot_time_msb=1001100010010000,
                latest_boot_time_lsb=1001100010010000,
                run_start_gps_time_msb=(24 << 24) | (60 << 15) | (2 << 10) | (0 << 4) | 0,
                run_end_gps_time_msb=(24 << 24) | (60 << 15) | (0 << 10) | (0 << 4) | 0,
                run_start_gps_time_lsb=0,
                run_end_gps_time_lsb=0,
            )
        ),
        conf,
        data,
        Mock(),
        Mock(),
        Mock(),
    )
    assert not data.running
    assert data.num_periods_rbv == 11


def test_when_boot_time_mismatch_then_hardware_reset_update_event_sets_data(
    conf: ControlConfig, data: Data
):
    data.running = True
    data.last_hardware_update_ok = False
    data.num_periods_rbv = 11
    data.latest_boot_time = gps_words_to_nanoseconds_since_epoch(1001100110011001, 1001100110011001)

    with (
        patch("kafka_dae_control.process_worker_event.set_period_mode") as mock_set_period_mode,
        patch("kafka_dae_control.process_worker_event.set_num_periods") as mock_set_num_periods,
        patch(
            "kafka_dae_control.process_worker_event.set_current_period"
        ) as mock_set_current_period,
        patch(
            "kafka_dae_control.process_worker_event.handle_frame_sync_sp_change"
        ) as mock_handle_frame_sync_sp_change,
        patch(
            "kafka_dae_control.process_worker_event.handle_frame_sync_delay_setpoint_change"
        ) as mock_handle_frame_sync_delay_setpoint_change,
        patch(
            "kafka_dae_control.process_worker_event.handle_vetoes_change"
        ) as mock_handle_vetoes_change,
        patch("kafka_dae_control.process_worker_event.set_running_state") as mock_set_running_state,
        patch("kafka_dae_control.process_worker_event.save_file") as mock_save_file,
    ):
        process_worker_event(
            PriorityQueue[QueueItem](),
            HardwareUpdateEvent(
                value=HardwareUpdate(
                    hw_running=True,
                    frame_sync_select=FrameSyncSelect.INTERNAL_TEST_CLOCK,
                    hard_vetoes=0b10001,
                    period_comp_current=12,
                    period_number_limit=13,
                    period_mode=PeriodMode.COMPUTER,
                    frame_sync_delay=123456,
                    run_start_gps_time_msb=(24 << 24) | (60 << 15) | (2 << 10) | (0 << 4) | 0,
                    run_end_gps_time_msb=(24 << 24) | (60 << 15) | (0 << 10) | (0 << 4) | 0,
                    run_start_gps_time_lsb=0,
                    run_end_gps_time_lsb=0,
                    latest_boot_time_msb=1001100110011001,
                    latest_boot_time_lsb=1001100010010000,
                )
            ),
            conf,
            data,
            Mock(),
            Mock(),
            MagicMock(),
        )
    # Assert that setters to various config are called.
    assert mock_set_period_mode.called
    assert mock_set_num_periods.called
    assert mock_set_current_period.called
    assert mock_handle_frame_sync_sp_change.called
    assert mock_handle_frame_sync_delay_setpoint_change.called
    assert mock_handle_vetoes_change.called
    assert mock_set_running_state.called
    assert mock_save_file.called
    assert data.running
    assert data.latest_boot_time == gps_words_to_nanoseconds_since_epoch(
        1001100110011001, 1001100010010000
    )


def test_when_hw_boot_time_missing_then_hardware_reset_update_event_does_not_save_file(
    conf: ControlConfig, data: Data
):
    data.running = True
    data.last_hardware_update_ok = False
    data.num_periods_rbv = 11
    data.latest_boot_time = gps_words_to_nanoseconds_since_epoch(1001100110011001, 1001100110011001)

    with (
        patch("kafka_dae_control.process_worker_event.set_period_mode") as mock_set_period_mode,
        patch("kafka_dae_control.process_worker_event.set_num_periods") as mock_set_num_periods,
        patch(
            "kafka_dae_control.process_worker_event.set_current_period"
        ) as mock_set_current_period,
        patch(
            "kafka_dae_control.process_worker_event.handle_frame_sync_sp_change"
        ) as mock_handle_frame_sync_sp_change,
        patch(
            "kafka_dae_control.process_worker_event.handle_frame_sync_delay_setpoint_change"
        ) as mock_handle_frame_sync_delay_setpoint_change,
        patch(
            "kafka_dae_control.process_worker_event.handle_vetoes_change"
        ) as mock_handle_vetoes_change,
        patch("kafka_dae_control.process_worker_event.set_running_state") as mock_set_running_state,
        patch("kafka_dae_control.process_worker_event.save_file") as mock_save_file,
    ):
        process_worker_event(
            PriorityQueue[QueueItem](),
            HardwareUpdateEvent(
                value=HardwareUpdate(
                    hw_running=True,
                    frame_sync_select=FrameSyncSelect.INTERNAL_TEST_CLOCK,
                    hard_vetoes=0b10001,
                    period_comp_current=12,
                    period_number_limit=13,
                    period_mode=PeriodMode.COMPUTER,
                    frame_sync_delay=123456,
                    run_start_gps_time_msb=(24 << 24) | (60 << 15) | (2 << 10) | (0 << 4) | 0,
                    run_end_gps_time_msb=(24 << 24) | (60 << 15) | (0 << 10) | (0 << 4) | 0,
                    run_start_gps_time_lsb=0,
                    run_end_gps_time_lsb=0,
                    latest_boot_time_msb=0,
                    latest_boot_time_lsb=0,
                )
            ),
            conf,
            data,
            Mock(),
            Mock(),
            MagicMock(),
        )
    # Assert that setters to various config are called.
    assert mock_set_period_mode.called
    assert mock_set_num_periods.called
    assert mock_set_current_period.called
    assert mock_handle_frame_sync_sp_change.called
    assert mock_handle_frame_sync_delay_setpoint_change.called
    assert mock_handle_vetoes_change.called
    assert mock_set_running_state.called
    mock_save_file.assert_not_called()
    assert data.running
    assert data.latest_boot_time == gps_words_to_nanoseconds_since_epoch(
        1001100110011001, 1001100110011001
    )


def test_when_hw_boot_time_resets_but_not_running_running_state_not_changed(
    conf: ControlConfig, data: Data
):
    data.running = False
    data.last_hardware_update_ok = False
    data.num_periods_rbv = 11
    data.latest_boot_time = gps_words_to_nanoseconds_since_epoch(1001100110011001, 1001100010010000)

    with (
        patch("kafka_dae_control.process_worker_event.set_period_mode") as mock_set_period_mode,
        patch("kafka_dae_control.process_worker_event.set_num_periods") as mock_set_num_periods,
        patch(
            "kafka_dae_control.process_worker_event.set_current_period"
        ) as mock_set_current_period,
        patch(
            "kafka_dae_control.process_worker_event.handle_frame_sync_sp_change"
        ) as mock_handle_frame_sync_sp_change,
        patch(
            "kafka_dae_control.process_worker_event.handle_frame_sync_delay_setpoint_change"
        ) as mock_handle_frame_sync_delay_setpoint_change,
        patch(
            "kafka_dae_control.process_worker_event.handle_vetoes_change"
        ) as mock_handle_vetoes_change,
        patch("kafka_dae_control.process_worker_event.set_running_state") as mock_set_running_state,
        patch("kafka_dae_control.process_worker_event.save_file") as mock_save_file,
    ):
        process_worker_event(
            PriorityQueue[QueueItem](),
            HardwareUpdateEvent(
                value=HardwareUpdate(
                    hw_running=False,
                    frame_sync_select=FrameSyncSelect.INTERNAL_TEST_CLOCK,
                    hard_vetoes=0b10001,
                    period_comp_current=12,
                    period_number_limit=13,
                    period_mode=PeriodMode.COMPUTER,
                    frame_sync_delay=123456,
                    run_start_gps_time_msb=(24 << 24) | (60 << 15) | (2 << 10) | (0 << 4) | 0,
                    run_end_gps_time_msb=(24 << 24) | (60 << 15) | (0 << 10) | (0 << 4) | 0,
                    run_start_gps_time_lsb=0,
                    run_end_gps_time_lsb=0,
                    latest_boot_time_msb=1001100110011001,
                    latest_boot_time_lsb=1001100110011001,
                )
            ),
            conf,
            data,
            Mock(),
            Mock(),
            MagicMock(),
        )
    # Assert that setters to various config are called.
    assert mock_set_period_mode.called
    assert mock_set_num_periods.called
    assert mock_set_current_period.called
    assert mock_handle_frame_sync_sp_change.called
    assert mock_handle_frame_sync_delay_setpoint_change.called
    assert mock_handle_vetoes_change.called
    mock_set_running_state.assert_not_called()
    assert mock_save_file.called
    assert data.running == False
    assert data.latest_boot_time == gps_words_to_nanoseconds_since_epoch(
        1001100110011001, 1001100110011001
    )
