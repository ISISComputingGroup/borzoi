# ruff:file-ignore [compare-to-empty-string]
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError

from kafka_dae_control.data import Data, DetectorSpectraMapping
from kafka_dae_control.save_restore import load_data, save_file


def test_save_restore_takes_data_and_saves_relevant_fields():
    d = Data(
        job_id="1234",
        run_number=2345,
        running=False,
        vetoes=[0, 1, 2, 1] * 8,
        detector_spectrum_mapping=DetectorSpectraMapping.model_validate(
            [{"det": 101, "spec": 1}, {"det": 102, "spec": 2}]
        ),
        latest_boot_time=10011001,
        num_periods_rbv=3,
        current_period_rbv=2,
    )

    m = MagicMock(spec=Path)
    m.exists.return_value = True

    mock_file = MagicMock()

    m.open.return_value.__enter__.return_value = mock_file

    save_file(d, state_file=m)

    written = json.loads("".join(call.args[0] for call in mock_file.write.mock_calls))

    assert written == {
        "job_id": "1234",
        "run_number": 2345,
        "vetoes": [
            0,
            1,
            2,
            1,
            0,
            1,
            2,
            1,
            0,
            1,
            2,
            1,
            0,
            1,
            2,
            1,
            0,
            1,
            2,
            1,
            0,
            1,
            2,
            1,
            0,
            1,
            2,
            1,
            0,
            1,
            2,
            1,
        ],
        "detector_spectrum_mapping": [{"det": 101, "spec": 1}, {"det": 102, "spec": 2}],
        "latest_boot_time": 10011001,
        "frame_sync_select_rbv": -1,
        "frame_sync_delay_rbv": 0,
        "period_mode_rbv": -1,
        "num_periods_rbv": 3,
        "current_period_rbv": 2,
        "running": False,
    }


def test_save_restore_loads_data_then_can_be_used_for_constructing_dataclass():
    m = MagicMock(spec=Path)
    m.exists.return_value = True

    mock_file = MagicMock()
    mock_file.read.return_value = """{
          "job_id": "e1bf4e61-9e3d-418b-988d-b50c63056ef8",
          "run_number": 1,
          "running": false,
          "num_periods_rbv": 3,
          "current_period_rbv":2,
          "vetoes": [0,1,2,1,0,1,2,1,0,1,2,1,0,1,2,1,0,1,2,1,0,1,2,1,0,1,2,1,0,1,2,1],
          "detector_spectrum_mapping": [{"det": 101, "spec": 1}, {"det": 102, "spec": 2}]
        }"""

    m.open.return_value.__enter__.return_value = mock_file

    d = load_data(m)

    assert d.job_id == "e1bf4e61-9e3d-418b-988d-b50c63056ef8"
    assert d.run_number == 1
    assert d.vetoes == [
        0,
        1,
        2,
        1,
        0,
        1,
        2,
        1,
        0,
        1,
        2,
        1,
        0,
        1,
        2,
        1,
        0,
        1,
        2,
        1,
        0,
        1,
        2,
        1,
        0,
        1,
        2,
        1,
        0,
        1,
        2,
        1,
    ]
    assert not d.running
    assert d.detector_spectrum_mapping.model_dump() == [
        {"det": 101, "spec": 1},
        {"det": 102, "spec": 2},
    ]
    assert d.num_periods_rbv == 3
    assert d.current_period_rbv == 2


def test_save_restore_file_not_found_defaults_correct():
    m = MagicMock(spec=Path)
    m.exists.return_value = False

    d = load_data(m)

    assert d.job_id == ""
    assert d.run_number == 0


def test_load_invalid_file_errors():
    m = MagicMock(spec=Path)
    m.exists.return_value = True

    mock_file = MagicMock()
    mock_file.read.return_value = """{
          "job_id": "e1bf4e61-9e3d-418b-988d-b50c63056ef8",
          "run_number": "blah"
        }"""  # wrong type for run_number

    m.open.return_value.__enter__.return_value = mock_file

    with pytest.raises(ValidationError):
        load_data(m)
