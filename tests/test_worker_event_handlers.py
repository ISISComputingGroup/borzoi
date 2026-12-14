import datetime
import ipaddress
import socket
import threading
from queue import PriorityQueue
from threading import RLock
from unittest.mock import MagicMock, Mock, patch

import numpy as np
import pytest
from confluent_kafka import KafkaError, Message
from streaming_data_types import (
    deserialise_6s4t,
    deserialise_pl72,
    deserialise_vc00,
)

from kafka_dae_control.config import ControlConfig
from kafka_dae_control.data import Data, DetectorSpectraMapping
from kafka_dae_control.defaults import (
    PAUSE_VETO_TOGGLE_BIT,
    RC_VETO_TOGGLE_BIT,
    FrameSyncSelect,
    PeriodMode,
    Registers,
    RunRegister,
)
from kafka_dae_control.event_with_error import EventWithError
from kafka_dae_control.queue_utils import QueueItem
from kafka_dae_control.worker_event_handlers import (
    delivery_report_set_error_or_done,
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
from tests.conftest import (
    FRAME_SYNC_DELAY_ADDRESS,
    FRAME_SYNC_SEL_ADDRESS,
    PERIOD_COMP_CURRENT_ADDRESS,
    PERIOD_CONTROL_ADDRESS,
    PERIOD_NUMBER_LIMIT_ADDRESS,
    RUNNING_REGISTER_ADDRESS,
    VETO_TOGGLE_ADDRESS,
)


def pause_or_resume_side_effect_set(  # ruff: ignore[too-many-parameters, too-many-positional-parameters]
    to_pause: bool,
    config: ControlConfig,
    data: Data,
    sock: socket.SocketType,
    sock_lock: threading.RLock,
    done_event: EventWithError,
):
    done_event.set()


def test_beginning_starts_hardware_sends_run_start_and_sets_running(
    data: Data, conf: ControlConfig
):
    conf.instrument_name = "TESTINST"
    data.run_number = 123
    data.running = False
    data.period_mode_sp = PeriodMode.EXTERNAL
    data.num_periods_sp = 69
    data.detector_spectrum_mapping = DetectorSpectraMapping.model_validate(
        [
            {"det": 101, "spec": 1},
            {"det": 102, "spec": 2},
        ]
    )
    producer = Mock()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    done_event = Mock()

    conf.board_ip = ipaddress.IPv4Address("127.0.0.1")
    conf.runinfo_topic = "run-info-topic"

    nexus_structure = '{"this_is_some_valid": "json"}'

    with (
        patch("kafka_dae_control.worker_event_handlers.write_verify") as write_verify,
        patch(
            "kafka_dae_control.worker_event_handlers.generate_nexus_structure",
            return_value=nexus_structure,
        ),
        patch(
            "kafka_dae_control.worker_event_handlers.handle_pause_or_resume",
            side_effect=pause_or_resume_side_effect_set,
        ) as mock_handle_pause_or_resume,
        patch(
            "kafka_dae_control.worker_event_handlers.read",
            return_value=1001001,
        ),
    ):
        producer.flush.side_effect = done_event.set()

        handle_begin(
            data=data,
            config=conf,
            producer=producer,
            sock=sock,
            sock_lock=sock_lock,
            done_event=done_event,
            queue=PriorityQueue[QueueItem](),
            to_pause=False,
        )

        assert not mock_handle_pause_or_resume.call_args[0][0]

        write_verify.assert_called_once()
        assert write_verify.call_args.kwargs["data"] == (
            RunRegister.ETHERNET_OVERRIDE
            | RunRegister.RUN_SIGNAL_ETH
            | RunRegister.STREAM_EMPTY_FRAMES
        )

        producer.produce.assert_called_once()
        topic, blob = producer.produce.call_args.args
        assert topic == "run-info-topic"

        run_start = deserialise_pl72(blob)
        assert run_start.job_id == data.job_id
        assert run_start.instrument_name == "TESTINST"
        assert run_start.control_topic == "run-info-topic"
        assert run_start.run_name == "TESTINST00000123"
        assert run_start.nexus_structure == nexus_structure
        assert run_start.n_periods == 69
        assert run_start.detector_spectrum_map is not None
        assert run_start.detector_spectrum_map[0].tolist() == [1, 2]
        assert run_start.detector_spectrum_map[1].tolist() == [101, 102]
        assert run_start.detector_spectrum_map[2] == 3

        producer.flush.assert_called_once()
        assert sock_lock.__enter__.called
        assert done_event.set.called


def test_ending_stops_hardware_sends_run_stop_sets_setup_and_increments_run_number(
    data: Data, conf: ControlConfig
):
    data.job_id = "job-id-123"
    data.run_number = 7
    data.running = True
    producer = Mock()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    done_event = Mock()

    conf.board_ip = ipaddress.IPv4Address("127.0.0.1")
    conf.runinfo_topic = "run-info-topic"

    with (
        patch(
            "kafka_dae_control.worker_event_handlers.write_AND_INV_then_verify"
        ) as write_and_inv_then_verify,
        patch(
            "kafka_dae_control.worker_event_handlers.read",
            return_value=1001001,
        ),
    ):
        producer.flush.side_effect = done_event.set()
        handle_end(
            data=data,
            config=conf,
            producer=producer,
            sock=sock,
            sock_lock=sock_lock,
            done_event=done_event,
            queue=PriorityQueue[QueueItem](),
        )

        write_and_inv_then_verify.assert_called_once()
        assert write_and_inv_then_verify.call_args.kwargs["data"] == RunRegister.ETHERNET_OVERRIDE

        producer.produce.assert_called_once()
        topic, blob = producer.produce.call_args.args
        assert topic == "run-info-topic"

        run_stop = deserialise_6s4t(blob)
        assert run_stop.job_id == "job-id-123"

        producer.flush.assert_called_once()
        assert data.run_number == 8

        assert sock_lock.__enter__.called
        assert done_event.set.called


def test_exception_during_begin_logs(
    data: Data, conf: ControlConfig, caplog: pytest.LogCaptureFixture
):
    data.running = False
    sock_lock = MagicMock(spec=RLock())
    sock_lock.__enter__.side_effect = Exception
    handle_begin(
        conf, data, Mock(), Mock(), sock_lock, Mock(), PriorityQueue[QueueItem](), to_pause=False
    )
    assert "Failed to start run:" in caplog.text


def test_exception_during_end_logs(
    data: Data, conf: ControlConfig, caplog: pytest.LogCaptureFixture
):
    data.running = True
    sock_lock = MagicMock(spec=RLock())
    sock_lock.__enter__.side_effect = Exception
    handle_end(
        conf,
        data,
        Mock(),
        Mock(),
        sock_lock,
        Mock(),
        PriorityQueue[QueueItem](),
    )
    assert "Failed to end run:" in caplog.text


def test_exception_during_begin_if_already_running(
    data: Data, conf: ControlConfig, caplog: pytest.LogCaptureFixture
):
    data.running = True
    sock_lock = MagicMock(spec=RLock())
    handle_begin(
        conf, data, Mock(), Mock(), sock_lock, Mock(), PriorityQueue[QueueItem](), to_pause=False
    )
    assert "The hardware is already running - doing nothing" in caplog.text


def test_exception_during_end_if_not_running(
    data: Data, conf: ControlConfig, caplog: pytest.LogCaptureFixture
):
    data.running = False
    sock_lock = MagicMock(spec=RLock())
    handle_end(
        conf,
        data,
        Mock(),
        Mock(),
        sock_lock,
        Mock(),
        PriorityQueue[QueueItem](),
    )
    assert "The hardware is already not running - doing nothing" in caplog.text


def test_begin_fails_to_pause_or_resume_errors(data: Data, conf: ControlConfig):
    producer = Mock()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    done_event = Mock()

    with (
        patch("kafka_dae_control.worker_event_handlers.write_verify"),
        patch(
            "kafka_dae_control.worker_event_handlers.generate_nexus_structure",
            return_value="",
        ),
        patch(
            "kafka_dae_control.worker_event_handlers.handle_pause_or_resume",
        ),
    ):
        handle_begin(
            data=data,
            config=conf,
            producer=producer,
            sock=sock,
            sock_lock=sock_lock,
            done_event=done_event,
            queue=PriorityQueue[QueueItem](),
            to_pause=False,
        )
        assert isinstance(done_event.err, OSError)


def test_period_set_to_one_if_in_soft_period_mode(data: Data, conf: ControlConfig):
    data.period_mode_sp = PeriodMode.COMPUTER
    data.current_period_sp = 10
    producer = Mock()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    done_event = Mock()

    with (
        patch("kafka_dae_control.worker_event_handlers.write_verify"),
        patch(
            "kafka_dae_control.worker_event_handlers.generate_nexus_structure",
            return_value="",
        ),
        patch(
            "kafka_dae_control.worker_event_handlers.handle_pause_or_resume",
            side_effect=pause_or_resume_side_effect_set,
        ),
    ):
        handle_begin(
            data=data,
            config=conf,
            producer=producer,
            sock=sock,
            sock_lock=sock_lock,
            done_event=done_event,
            queue=PriorityQueue[QueueItem](),
            to_pause=False,
        )

        assert data.current_period_sp == 1


def test_period_cannot_be_set_back_to_one_when_beginning_and_errors_then_error_propagated(
    data: Data, conf: ControlConfig
):
    data.period_mode_sp = PeriodMode.COMPUTER
    data.current_period_sp = 10
    producer = Mock()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    done_event = Mock()

    def _set_error(  # ruff: ignore [too-many-parameters, too-many-positional-parameters]
        value: int,
        config: ControlConfig,
        data: Data,
        sock: socket.SocketType,
        sock_lock: threading.RLock,
        done_event: EventWithError,
    ):
        done_event.err = Exception("something happened")

    with (
        patch("kafka_dae_control.worker_event_handlers.write_verify"),
        patch(
            "kafka_dae_control.worker_event_handlers.generate_nexus_structure",
            return_value="",
        ),
        patch(
            "kafka_dae_control.worker_event_handlers.handle_pause_or_resume",
            side_effect=pause_or_resume_side_effect_set,
        ),
        patch("kafka_dae_control.worker_event_handlers.set_current_period", side_effect=_set_error),
    ):
        handle_begin(
            data=data,
            config=conf,
            producer=producer,
            sock=sock,
            sock_lock=sock_lock,
            done_event=done_event,
            queue=PriorityQueue[QueueItem](),
            to_pause=False,
        )

        assert isinstance(done_event.err, OSError)


def test_period_cannot_be_set_back_to_one_when_beginning_and_is_not_set_then_error_raised(
    data: Data, conf: ControlConfig
):
    data.period_mode_sp = PeriodMode.COMPUTER
    data.current_period_sp = 10
    producer = Mock()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    done_event = Mock()

    with (
        patch("kafka_dae_control.worker_event_handlers.write_verify"),
        patch(
            "kafka_dae_control.worker_event_handlers.generate_nexus_structure",
            return_value="",
        ),
        patch(
            "kafka_dae_control.worker_event_handlers.handle_pause_or_resume",
            side_effect=pause_or_resume_side_effect_set,
        ),
        patch("kafka_dae_control.worker_event_handlers.set_current_period"),
    ):
        handle_begin(
            data=data,
            config=conf,
            producer=producer,
            sock=sock,
            sock_lock=sock_lock,
            done_event=done_event,
            queue=PriorityQueue[QueueItem](),
            to_pause=False,
        )

        assert isinstance(done_event.err, OSError)


def test_delivery_report_cb_sets_error_if_error():
    done_event = EventWithError()
    error = KafkaError(error=KafkaError.KAFKA_STORAGE_ERROR)  # pyright: ignore[reportCallIssue]
    delivery_report_set_error_or_done(done_event, error, Message())
    assert "Error with kafka delivery: KAFKA_STORAGE_ERROR" in str(done_event.err)
    assert done_event.is_set()


def test_delivery_report_cb_calls_set_if_no_error():
    done_event = EventWithError()
    msg = Message(topic="mytopic123", value=b"myvalue234")
    delivery_report_set_error_or_done(done_event, None, msg)
    assert done_event.is_set()


@pytest.mark.parametrize(
    "frame_sync_select",
    [FrameSyncSelect.INTERNAL_TEST_CLOCK, FrameSyncSelect.SMP, FrameSyncSelect.ISIS],
)
@patch("kafka_dae_control.worker_event_handlers.write_verify")
def test_frame_sync_select_change_writes_to_hardware(
    mock_write_verify: Mock, data: Data, conf: ControlConfig, frame_sync_select: FrameSyncSelect
):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    handle_frame_sync_sp_change(frame_sync_select, conf, data, sock, sock_lock, done_event)
    assert mock_write_verify.call_args[1]["address"] == FRAME_SYNC_SEL_ADDRESS
    assert mock_write_verify.call_args[1]["data"] == frame_sync_select.value
    assert done_event.is_set()


@patch("kafka_dae_control.worker_event_handlers.write_verify", side_effect=Exception)
def test_frame_sync_select_failed_to_write_sets_err(
    m: Mock,
    data: Data,
    conf: ControlConfig,
):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    handle_frame_sync_sp_change(
        FrameSyncSelect.INTERNAL_TEST_CLOCK, conf, data, sock, sock_lock, done_event
    )
    assert done_event.err is not None
    assert done_event.is_set()


@patch("kafka_dae_control.worker_event_handlers.write_verify")
def test_vetoes_change_writes_to_hardware(
    mock_write_verify: Mock,
    data: Data,
    conf: ControlConfig,
):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    producer = Mock()
    handle_vetoes_change(
        np.array(
            [
                1,
                0,
                2,
                0,
                1,
                2,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
            ]
        ),
        conf,
        data,
        producer,
        sock,
        sock_lock,
        done_event,
    )

    assert (
        deserialise_vc00(producer.mock_calls[0][2]["value"]).vetoes
        == 0b0000_0000_0000_0000_0000_0000_0011_0101
    )

    assert (
        mock_write_verify.call_args[1]["address"]
        == conf.register_map[Registers.VETO_CONTROL_REGISTER]
    )
    assert mock_write_verify.call_args[1]["data"] == 0b0000_0000_0000_0000_0000_0000_0010_0100
    assert data.vetoes == [
        1,
        0,
        2,
        0,
        1,
        2,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
    ]


@patch("kafka_dae_control.worker_event_handlers.write_verify", side_effect=Exception)
def test_vetoes_change_failed_to_write_sets_err(
    mock_write_verify: Mock,
    data: Data,
    conf: ControlConfig,
):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    producer = Mock()
    handle_vetoes_change(np.array([2, 0, 1, 2]), conf, data, producer, sock, sock_lock, done_event)

    assert done_event.err is not None
    assert done_event.is_set()


@patch("kafka_dae_control.worker_event_handlers.write_verify")
def test_set_num_periods_writes_to_hardware(
    mock_write_verify: Mock, data: Data, conf: ControlConfig
):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    set_num_periods(123, conf, data, sock, sock_lock, done_event)
    assert mock_write_verify.call_args[1]["address"] == PERIOD_NUMBER_LIMIT_ADDRESS
    assert mock_write_verify.call_args[1]["data"] == 123
    assert done_event.is_set()


@patch("kafka_dae_control.worker_event_handlers.write_verify", side_effect=Exception)
def test_set_num_periods_fails_errors(m: Mock, data: Data, conf: ControlConfig):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    set_num_periods(1, conf, data, sock, sock_lock, done_event)
    assert done_event.err is not None
    assert done_event.is_set()


@patch("kafka_dae_control.worker_event_handlers.write_verify")
def test_set_current_period_writes_zero_indexed_to_hardware(
    mock_write_verify: Mock, data: Data, conf: ControlConfig
):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    set_current_period(234, conf, data, sock, sock_lock, done_event)
    assert mock_write_verify.call_args[1]["address"] == PERIOD_COMP_CURRENT_ADDRESS
    assert mock_write_verify.call_args[1]["data"] == 233
    assert done_event.is_set()


@patch("kafka_dae_control.worker_event_handlers.write_verify", side_effect=Exception)
def test_set_current_period_fails_errors(m: Mock, data: Data, conf: ControlConfig):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    set_current_period(2, conf, data, sock, sock_lock, done_event)
    assert done_event.err is not None
    assert done_event.is_set()


@pytest.mark.parametrize(
    "period_mode",
    [PeriodMode.LOOK_UP_TABLE, PeriodMode.EXTERNAL, PeriodMode.COMPUTER],
)
@patch("kafka_dae_control.worker_event_handlers.write_verify")
def test_set_period_mode_writes_to_hardware(
    mock_write_verify: Mock, data: Data, conf: ControlConfig, period_mode: PeriodMode
):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    set_period_mode(period_mode, conf, data, sock, sock_lock, done_event)
    assert mock_write_verify.call_args[1]["address"] == PERIOD_CONTROL_ADDRESS
    assert mock_write_verify.call_args[1]["data"] == period_mode.value
    assert done_event.is_set()
    assert data.period_mode_sp == period_mode


@patch("kafka_dae_control.worker_event_handlers.write_verify", side_effect=Exception)
def test_set_period_mode_fails_errors(m: Mock, data: Data, conf: ControlConfig):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    set_period_mode(PeriodMode.LOOK_UP_TABLE, conf, data, sock, sock_lock, done_event)
    assert done_event.err is not None


@patch("kafka_dae_control.worker_event_handlers.write_OR_then_verify")
def test_run_control_update_out_of_range_writes_to_hardware(
    mock_write_verify: Mock, data: Data, conf: ControlConfig
):
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    handle_run_control_update(True, conf, sock, sock_lock)
    assert mock_write_verify.call_args[1]["address"] == VETO_TOGGLE_ADDRESS
    assert mock_write_verify.call_args[1]["data"] == 1 << RC_VETO_TOGGLE_BIT


@patch("kafka_dae_control.worker_event_handlers.write_AND_INV_then_verify")
def test_run_control_in_range_writes_to_hardware(
    mock_write_verify: Mock, data: Data, conf: ControlConfig
):
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    handle_run_control_update(False, conf, sock, sock_lock)
    assert mock_write_verify.call_args[1]["address"] == VETO_TOGGLE_ADDRESS
    assert mock_write_verify.call_args[1]["data"] == 1 << RC_VETO_TOGGLE_BIT


@patch("kafka_dae_control.worker_event_handlers._update_software_veto_bit", side_effect=Exception)
def test_run_control_errors_logs(
    m: Mock, data: Data, conf: ControlConfig, caplog: pytest.LogCaptureFixture
):
    handle_run_control_update(False, conf, Mock(), MagicMock(spec=RLock()))
    assert "Failed to handle run control update" in caplog.text


@patch("kafka_dae_control.worker_event_handlers.write_OR_then_verify")
def test_pause_writes_to_hardware(mock_write_verify: Mock, data: Data, conf: ControlConfig):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    handle_pause_or_resume(True, conf, data, sock, sock_lock, done_event)
    assert mock_write_verify.call_args[1]["address"] == VETO_TOGGLE_ADDRESS
    assert mock_write_verify.call_args[1]["data"] == 1 << PAUSE_VETO_TOGGLE_BIT


@patch("kafka_dae_control.worker_event_handlers.write_AND_INV_then_verify")
def test_resume_writes_to_hardware(mock_write_verify: Mock, data: Data, conf: ControlConfig):
    done_event = EventWithError()
    data.paused = True
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    handle_pause_or_resume(False, conf, data, sock, sock_lock, done_event)
    assert mock_write_verify.call_args[1]["address"] == VETO_TOGGLE_ADDRESS
    assert mock_write_verify.call_args[1]["data"] == 1 << PAUSE_VETO_TOGGLE_BIT


@patch("kafka_dae_control.worker_event_handlers._update_software_veto_bit", side_effect=Exception)
def test_resume_fails_to_write_errors(
    m: Mock, data: Data, conf: ControlConfig, caplog: pytest.LogCaptureFixture
):
    data.paused = True
    done_event = EventWithError()
    handle_pause_or_resume(False, conf, data, Mock(), MagicMock(spec=RLock()), done_event)
    assert done_event.err is not None
    assert "Failed to pause/resume" in caplog.text


@patch("kafka_dae_control.worker_event_handlers.write_verify")
def test_change_frame_sync_delay_writes_to_hardware(
    mock_write_verify: Mock, data: Data, conf: ControlConfig
):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    handle_frame_sync_delay_setpoint_change(123456, conf, data, sock, sock_lock, done_event)
    assert mock_write_verify.call_args[1]["address"] == FRAME_SYNC_DELAY_ADDRESS
    assert mock_write_verify.call_args[1]["data"] == 123456
    assert done_event.is_set()


@patch("kafka_dae_control.worker_event_handlers.write_verify", side_effect=Exception)
def test_change_frame_sync_delay_fails_to_write_to_hardware(
    mock_write_verify: Mock, data: Data, conf: ControlConfig, caplog: pytest.LogCaptureFixture
):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    handle_frame_sync_delay_setpoint_change(123456, conf, data, sock, sock_lock, done_event)
    assert "Failed to set frame_sync_delay" in caplog.text
    assert done_event.is_set()
    assert done_event.err is not None


def test_exception_during_end_in_gpstime_read_logs(
    data: Data, conf: ControlConfig, caplog: pytest.LogCaptureFixture
):
    data.running = True
    sock_lock = MagicMock(spec=RLock())
    with (
        patch("kafka_dae_control.worker_event_handlers.write_AND_INV_then_verify"),
        patch(
            "kafka_dae_control.worker_event_handlers.read",
            side_effect=Exception,
        ),
    ):
        handle_end(
            conf,
            data,
            Mock(),
            Mock(),
            sock_lock,
            Mock(),
            PriorityQueue[QueueItem](),
        )
        assert "Failed to read the GPS time words: " in caplog.text


def test_abort_does_not_increment_run_number(
    data: Data, conf: ControlConfig, caplog: pytest.LogCaptureFixture
):
    data.job_id = "job-id-123"
    data.run_number = 7
    data.running = True
    producer = Mock()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    done_event = Mock()

    with patch("kafka_dae_control.worker_event_handlers.write_AND_INV_then_verify"):
        producer.flush.side_effect = done_event.set()
        handle_end(
            data=data,
            config=conf,
            producer=producer,
            sock=sock,
            sock_lock=sock_lock,
            done_event=done_event,
            queue=PriorityQueue[QueueItem](),
            abort=True,
        )
        assert data.run_number == 7


def test_recover_sends_same_run_start_blob_with_different_job_id(data: Data, conf: ControlConfig):
    data.run_number = 123
    data.running = False
    data.job_id = "job-12345"

    data.most_recent_run_start_args = {
        "job_id": "job-12345",
        "filename": "blah.nxs",
        "start_time": datetime.MINYEAR,
        "run_name": "blah1",
        "nexus_structure": "{}",
        "instrument_name": "aninstrument",
        "control_topic": "run-info-topic",
        "n_periods": 234,
    }
    producer = Mock()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    done_event = Mock()

    conf.board_ip = ipaddress.IPv4Address("127.0.0.1")
    conf.runinfo_topic = "run-info-topic"

    with (
        patch("kafka_dae_control.worker_event_handlers.write_verify"),
        patch(
            "kafka_dae_control.worker_event_handlers.handle_pause_or_resume",
            side_effect=pause_or_resume_side_effect_set,
        ),
    ):
        producer.flush.side_effect = done_event.set()

        handle_begin(
            data=data,
            config=conf,
            producer=producer,
            sock=sock,
            sock_lock=sock_lock,
            done_event=done_event,
            queue=PriorityQueue[QueueItem](),
            to_pause=False,
            to_recover=True,
        )

        producer.produce.assert_called_once()
        topic, blob = producer.produce.call_args.args
        assert topic == "run-info-topic"

        run_start = deserialise_pl72(blob)
        assert run_start.job_id != "job-12345"
        assert run_start.instrument_name == "aninstrument"
        assert run_start.control_topic == "run-info-topic"
        assert run_start.run_name == "blah1"
        assert run_start.nexus_structure == "{}"
        assert run_start.n_periods == 234
        assert data.run_number == 123


def test_recover_with_no_recent_run_start_raises(data: Data, conf: ControlConfig):
    data.running = False
    data.most_recent_run_start_args = {}
    with pytest.raises(OSError, match=r"Cannot recover run - last run start does not exist."):
        handle_begin(
            config=conf,
            data=data,
            producer=Mock(),
            sock=Mock(),
            sock_lock=MagicMock(spec=RLock()),
            done_event=Mock(),
            queue=Mock(),
            to_pause=False,
            to_recover=True,
        )


@patch("kafka_dae_control.worker_event_handlers.write_verify")
def test_set_running_state_updates_hardware(
    mock_write_verify: Mock, data: Data, conf: ControlConfig
):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    set_running_state(conf, sock, sock_lock, done_event)
    assert mock_write_verify.call_args[1]["address"] == RUNNING_REGISTER_ADDRESS
    assert done_event.is_set()


@patch("kafka_dae_control.worker_event_handlers.write_verify", side_effect=Exception)
def test_set_running_state_throws_error(
    mock_write_verify: Mock, data: Data, conf: ControlConfig, caplog: pytest.LogCaptureFixture
):
    done_event = EventWithError()
    sock = Mock()
    sock_lock = MagicMock(spec=RLock())
    set_running_state(conf, sock, sock_lock, done_event)
    assert mock_write_verify.call_args[1]["address"] == RUNNING_REGISTER_ADDRESS
    assert done_event.is_set()
    assert "Failed to set running status:" in caplog.text
    assert done_event.err is not None
