import geopandas as gp
from shapely import Point

from sharkadm.validators import Validator
from sharkadm.validators.base import DataHolderProtocol


class ValidatePositionInOcean(Validator):
    _display_name = "Position in ocean"

    def __init__(
        self,
        ocean_shapefile: gp.GeoDataFrame,
        station_name_key="reported_station_name",
        latitude_key="LATIT",
        longitude_key="LONGI",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self._ocean_shapefile = ocean_shapefile
        self._station_name_key = station_name_key
        self._latitude_key = latitude_key
        self._longitude_key = longitude_key
        self._validation_columns = (latitude_key, longitude_key)

    @staticmethod
    def get_validator_description() -> str:
        return "Checks if station coordinates are in the ocean."

    def _validate(self, data_holder: DataHolderProtocol) -> None:
        if self._ocean_shapefile.empty:
            self._log_fail(
                "Could not validate if positions are in ocean "
                "because validator has no ocean shapefile."
            )
            return

        for (name, latitude, longitude), data in data_holder.data.group_by(
            [self._station_name_key, self._latitude_key, self._longitude_key]
        ):
            try:
                point = Point(longitude, latitude)
            except (TypeError, ValueError):
                self._log_fail(f"Station '{name}': missing or invalid coordinates.")
                continue
            if self._ocean_shapefile.contains(point).any():
                self._log_success(f"Station '{name}' is inside ocean.")
            else:
                if (
                    "reported_latitude" in data.columns
                    and "reported_longitude" in data.columns
                ):
                    lat = data["reported_latitude"].first()
                    lon = data["reported_longitude"].first()
                else:
                    lat = float(latitude)
                    lon = float(longitude)
                self._log_fail(
                    msg=f"Station '{name}' at {lat}, {lon} is not inside ocean.",
                    row_numbers=data["row_number"].to_list(),
                )
