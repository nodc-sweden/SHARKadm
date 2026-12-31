import logging
import re

from ..data import PolarsDataHolder
from .base import Validator

logger = logging.getLogger(__name__)


class ValidateReportedPosition(Validator):
    LAT_PATTERNS = (
        re.compile(r"^\d{2,4}\.?\d*$"),
        re.compile(r"^\d{7}\.?\d*$"),
    )
    LON_PATTERNS = (
        re.compile(r"^\d{2,4}\.?\d*$"),
        re.compile(r"^\d{6}\.?\d*$"),
    )

    lat_columns = (
        "visit_reported_latitude",
        "sample_reported_latitude",
        "reported_latitude",
    )

    lon_columns = (
        "visit_reported_longitude",
        "sample_reported_longitude",
        "reported_longitude",
    )

    @staticmethod
    def get_validator_description() -> str:
        return "Checks valid formats for reported longitude och latitude columns"

    def _validate(self, data_holder: PolarsDataHolder) -> None:
        lat_columns = [col for col in self.lat_columns if col in data_holder.data.columns]
        lon_columns = [col for col in self.lon_columns if col in data_holder.data.columns]

        lat_col, lon_col = lat_columns[0], lon_columns[0]
        for (lat, lon), df in data_holder.data.group_by(lat_col, lon_col):
            if not any(reg.match(lat) for reg in self.LAT_PATTERNS):
                self._log_fail(
                    f"Reported latitude {lat} in column {lat_col} has unknown format",
                    column=lat_col,
                    row_numbers=list(df["row_number"]),
                )
            if not any(reg.match(lon) for reg in self.LON_PATTERNS):
                self._log_fail(
                    f"Reported longitude {lon} in column {lon_col} has unknown format",
                    column=lon_col,
                    row_numbers=list(df["row_number"]),
                )


class ValidateLatLargerThanLon(Validator):
    lat_col = "visit_reported_latitude"
    lon_col = "visit_reported_longitude"

    @staticmethod
    def get_validator_description() -> str:
        return "Check that lat is larger than lon"

    def _validate(self, data_holder: PolarsDataHolder) -> None:
        pass
