from unittest.mock import Mock, patch

import polars as pl
import pytest
from nodc_config import Config

from sharkadm import adm_logger
from sharkadm.validators import (
    AssertCombination,
    ValidateAirpres,
    ValidateCommonValuesByVisit,
    ValidateCoordinatesDm,
    ValidateDateAndTime,
    ValidatePositiveValues,
    ValidateReportedPosition,
    ValidateSampleDepth,
    ValidateScientificNameIsTranslated,
)


@pytest.fixture
def validation_logs(polars_data_frame_holder_class):
    def run(validator, **values):
        data = pl.DataFrame([{"row_number": 7, **values}])
        holder = polars_data_frame_holder_class(data, nodc_conf=Mock(spec=Config))
        adm_logger.reset_log()
        with patch("sharkadm.config.get_all_data_types") as data_types:
            data_types.side_effect = (holder.data_type_internal,)
            validator.validate(holder)
        return [r for r in adm_logger.data if r["log_type"] == adm_logger.VALIDATION]

    return run


@pytest.mark.parametrize("value, success", [("1010", True), ("800", False)])
def test_result_identifies_checked_column(validation_logs, value, success):
    (log,) = validation_logs(
        ValidateAirpres(),
        visit_date="2024-01-01",
        reported_station_name="A",
        air_pressure_hpa=value,
    )
    assert log["validation_success"] is success
    assert log["columns"] == ["air_pressure_hpa"]
    if not success:
        assert log["row_numbers"] == [7]


def test_missing_context_only_reports_absent_columns(validation_logs):
    (log,) = validation_logs(
        ValidateAirpres(), visit_date="2024-01-01", air_pressure_hpa="1010"
    )
    assert log["columns"] == ["reported_station_name"]


def test_depth_comparison_reports_both_inputs(validation_logs):
    (log,) = validation_logs(
        ValidateSampleDepth(),
        visit_date="2024-01-01",
        reported_station_name="A",
        sample_depth_m="20",
        water_depth_m="10",
    )
    assert set(log["columns"]) == {"sample_depth_m", "water_depth_m"}
    assert log["row_numbers"] == [7]


def test_missing_input_overrides_default_pair(validation_logs):
    (log,) = validation_logs(ValidateSampleDepth(), water_depth_m="10")
    assert log["columns"] == ["sample_depth_m"]
    assert log["validation_success"] is False


@pytest.mark.parametrize(
    "date, time, columns",
    [
        ("2024-01-01", "13:37", {"sample_date", "sample_time"}),
        ("invalid", "13:37", {"sample_date"}),
        ("2024-01-01", "25:00", {"sample_time"}),
    ],
)
def test_date_fallback_and_individual_errors(validation_logs, date, time, columns):
    (log,) = validation_logs(ValidateDateAndTime(), sample_date=date, sample_time=time)
    assert set(log["columns"]) == columns


def test_custom_station_coordinates(validation_logs):
    validator = ValidateCoordinatesDm(latitude_dm_column="lat", longitude_dm_column="lon")
    (log,) = validation_logs(validator, lat="5900", lon="1100")
    assert set(log["columns"]) == {"lat", "lon"}


def test_reported_position_only_names_columns_checked(validation_logs):
    (log,) = validation_logs(
        ValidateReportedPosition(), reported_latitude="bad", reported_longitude="1100"
    )
    assert log["columns"] == ["reported_latitude"]


def test_multiple_value_errors_keep_separate_columns(validation_logs):
    logs = validation_logs(ValidatePositiveValues(("a", "b")), a="-1", b="2")
    assert [(log["column"], log["columns"]) for log in logs] == [
        ("a", ["a"]),
        ("b", ["b"]),
    ]


def test_common_values_only_reports_checked_metadata(validation_logs):
    validator = ValidateCommonValuesByVisit(("a", "b"))
    (log,) = validation_logs(validator, visit_date="2024-01-01", a="A")
    assert log["columns"] == ["a"]
    (log,) = validation_logs(validator, visit_date="2024-01-01")
    assert set(log["columns"]) == {"a", "b"}
    assert log["validation_success"] is False


def test_combination_reports_missing_or_compared_columns(validation_logs):
    validator = AssertCombination(valid_combinations=["a-b"], columns=["first", "last"])
    (log,) = validation_logs(validator, first="a")
    assert log["columns"] == ["last"]
    (log,) = validation_logs(validator, first="a", last="c")
    assert set(log["columns"]) == {"first", "last"}


def test_direct_validation_message_reports_source_and_target(validation_logs):
    (log,) = validation_logs(
        ValidateScientificNameIsTranslated(),
        reported_scientific_name="A",
        scientific_name="B",
    )
    assert set(log["columns"]) == {"reported_scientific_name", "scientific_name"}
