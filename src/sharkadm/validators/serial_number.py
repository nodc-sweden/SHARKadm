import logging

import polars as pl

from sharkadm.sharkadm_logger import adm_logger
from sharkadm.transformers.base import PolarsDataHolderProtocol
from sharkadm.validators import Validator

logger = logging.getLogger(__name__)


class ValidateSerialNumber(Validator):
    _display_name = "Serial numbers"

    _datetime_column = "datetime"
    _serial_number_column = "visit_id"

    @staticmethod
    def get_validator_description() -> str:
        return "Check if serial numbers are chronological"

    def _validate(self, data_holder: PolarsDataHolderProtocol) -> None:
        validated_data = data_holder.data.sort(
            [self._serial_number_column, self._datetime_column]
        ).with_columns(
            (
                (
                    (
                        pl.col(self._datetime_column)
                        > pl.col(self._datetime_column).shift(1)
                    )
                    & (
                        pl.col(self._serial_number_column)
                        .str.strip_chars()
                        .cast(pl.Int16, strict=False)
                        > pl.col(self._serial_number_column)
                        .shift(1)
                        .str.strip_chars()
                        .cast(pl.Int16, strict=False)
                    )
                )
                | (
                    (
                        pl.col(self._datetime_column)
                        == pl.col(self._datetime_column).shift(1)
                    )
                    & (
                        pl.col(self._serial_number_column)
                        == pl.col(self._serial_number_column).shift(1)
                    )
                )
            ).alias("chronological_visit_id"),
            (pl.col(self._serial_number_column).str.contains(r"^\d{4}$")).alias(
                "formatted_visit_id"
            ),
        )

        error_found = False
        if not validated_data["chronological_visit_id"].drop_nans().all():
            error_found |= True
            for row in (
                validated_data.with_columns(
                    pl.col(self._serial_number_column)
                    .shift(1)
                    .alias("_previous_serial_number"),
                    pl.col(self._datetime_column).shift(1).alias("_previous_datetime"),
                )
                .filter(~pl.col("chronological_visit_id"))
                .iter_rows(named=True)
            ):
                self._log_fail(
                    f"Serial number '{row[self._serial_number_column]}' "
                    f"({row[self._datetime_column]}) is not chronological. "
                    f"Preceeded by '{row['_previous_serial_number']}' "
                    f"({row['_previous_datetime']})",
                    row_number=row["row_number"],
                    columns=[self._serial_number_column, self._datetime_column],
                )

        if not validated_data["formatted_visit_id"].all():
            error_found |= True
            for row in validated_data.filter(~pl.col("formatted_visit_id")).iter_rows(
                named=True
            ):
                self._log_fail(
                    f"Serial number '{row[self._serial_number_column]}' "
                    f"is not correctly formatted.",
                    row_number=row["row_number"],
                    column=self._serial_number_column,
                )

        if not error_found:
            self._log_success(
                msg="All serial numbers are chronological and correctly formatted.",
                level=adm_logger.INFO,
                columns=[self._serial_number_column, self._datetime_column],
            )
