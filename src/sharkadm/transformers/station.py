import polars as pl

from sharkadm.data import PolarsDataHolder
from sharkadm.sharkadm_logger import adm_logger
from sharkadm.sharkadm_operator import OperatorsInfo, get_single_operators_info
from sharkadm.transformers.base import PolarsTransformer

nodc_station = None
try:
    import nodc_station
except ModuleNotFoundError as e:
    module_name = str(e).split("'")[-2]
    adm_logger.log_workflow(
        f'Could not import package "{module_name}" in module {__name__}. '
        f"You need to install this dependency if you want to use this module.",
        level=adm_logger.WARNING,
    )


class PolarsSetStationNameFromReportedStationNameIfMissing(PolarsTransformer):
    source_col = "reported_station_name"
    col_to_set = "station_name"

    @staticmethod
    def get_transformer_description() -> str:
        return (
            f"Sets {PolarsSetStationNameFromReportedStationNameIfMissing.source_col} "
            f"to {PolarsSetStationNameFromReportedStationNameIfMissing.col_to_set} "
            f"if missing"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        if self.col_to_set not in data_holder.data.columns:
            data_holder.data = data_holder.data.with_columns(
                pl.col(self.source_col).alias(self.col_to_set)
            )
            adm_logger.log_transformation(
                f"Missing {self.col_to_set} set "
                f"from {self.source_col} "
                f"(all {len(data_holder.data)} places)",
                level=adm_logger.DEBUG,
            )
        else:
            mask = pl.col(self.col_to_set) == ""
            missing_df = data_holder.data.filter(mask)
            if not len(missing_df):
                return
            data_holder.data = data_holder.data.with_columns(
                pl.when(mask)
                .then(pl.col(self.source_col))
                .otherwise(pl.col(self.col_to_set))
                .alias(self.col_to_set)
            )
            adm_logger.log_transformation(
                f"Missing {self.col_to_set} set "
                f"from {self.source_col} "
                f"({len(missing_df)} places)",
                level=adm_logger.DEBUG,
            )


class PolarsCopyReportedStationNameToStationName(PolarsTransformer):
    valid_data_types = ("plankton_imaging",)

    source_col = "reported_station_name"
    col_to_set = "station_name"

    @staticmethod
    def get_transformer_description() -> str:
        return (
            f"Copies {PolarsCopyReportedStationNameToStationName.source_col} to "
            f"{PolarsCopyReportedStationNameToStationName.col_to_set}"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        data_holder.data = data_holder.data.with_columns(
            pl.col(self.source_col).alias(self.col_to_set)
        )


class PolarsAddStationInfo(PolarsTransformer):
    source_lat_column = "sample_latitude_dd"
    source_lon_column = "sample_longitude_dd"
    reported_station_col = "reported_station_name"
    columns_to_set = (
        "station_name",
        "station_id",
        "sample_location_id",
        "station_viss_eu_id",
        "distance_to_matched_station",
    )

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._station_synonyms = {}
        self._loaded_stations_info = {}

    @staticmethod
    def get_transformer_description() -> str:
        return "Adds station information to all places"

    def _transform(self, data_holder: PolarsDataHolder) -> OperatorsInfo | None:
        if not nodc_station:
            msg = 'Package "nodc_station" not found. '
            "You need to install this dependency if you want to use this "
            "transformer."
            self._log(
                msg,
                level=adm_logger.WARNING,
            )
            return get_single_operators_info(msg=msg, success=False)
        self._stations = nodc_station.get_station_object(
            data_holder.config,
            case_sensitive=self._kwargs.get("case_sensitive", False),
            ignore_spaces=self._kwargs.get("ignore_spaces", True),
        )
        self._create_columns_if_missing(data_holder)

        for (lat_str, lon_str, reported_station), df in data_holder.data.group_by(
            [self.source_lat_column, self.source_lon_column, self.reported_station_col]
        ):
            if not (lat_str and lon_str):
                rows = list(df["row_number"])
                self._log(
                    adm_logger.feedback.missing_position(
                        rows=sorted(set(df["row_number"]))
                    ),
                    level=adm_logger.ERROR,
                    purpose=adm_logger.FEEDBACK,
                )  # Ska kanske vara i validator istället
                self._log(
                    f"Missing {self.source_lat_column} and/or {self.source_lon_column}",
                    row_numbers=rows,
                    level=adm_logger.ERROR,
                )
                continue

            lat = float(lat_str)
            lon = float(lon_str)

            matching_stations = self._stations.get_matching_stations(
                # matching_stations = nodc_station.get_matching_stations(
                name=reported_station,
                lat_dd=lat,
                lon_dd=lon,
            )
            if not matching_stations:
                self._log(
                    f"No matching station found for station {reported_station} "
                    f"at position {lat}:{lon}",
                    level=adm_logger.WARNING,
                )
                continue

            accepted_station = matching_stations.get_accepted_station()
            if not accepted_station:
                closest_station = matching_stations.get_closest_station()
                synonym_station = matching_stations.get_accepted_station_by_name_only()
                distance = f"{closest_station.distance:,}".replace(",", " ")
                msg = (
                    f"No accepted station found for station {reported_station} "
                    f"at position {lat} : {lon}. "
                    f"Closest station is {closest_station.station} "
                    f"({distance} m)."
                )
                if synonym_station:
                    distance = f"{synonym_station.distance:,}".replace(",", " ")
                    msg = (
                        f"{msg} Synonym matches station {synonym_station.station} "
                        f"({distance} m)"
                    )
                self._log(
                    msg,
                    level=adm_logger.WARNING,
                )
                continue

            if reported_station != accepted_station.station:
                self._log(
                    f"Station name translated: "
                    f"{reported_station} -> {accepted_station.station}",
                    level=adm_logger.INFO,
                )

            condition = (
                (pl.col(self.reported_station_col) == reported_station)
                & (pl.col(self.source_lat_column) == lat_str)
                & (pl.col(self.source_lon_column) == lon_str)
            )

            data_holder.data = data_holder.data.with_columns(
                [
                    pl.when(condition)
                    .then(pl.lit(accepted_station.station))
                    .otherwise(pl.col("station_name"))
                    .alias("station_name"),
                    pl.when(condition)
                    .then(pl.lit(accepted_station.reg_id_group))
                    .otherwise(pl.col("station_id"))
                    .alias("station_id"),
                    pl.when(condition)
                    .then(pl.lit(accepted_station.reg_id))
                    .otherwise(pl.col("sample_location_id"))
                    .alias("sample_location_id"),
                    pl.when(condition)
                    .then(pl.lit(accepted_station.eu_cd))
                    .otherwise(pl.col("station_viss_eu_id"))
                    .alias("station_viss_eu_id"),
                    pl.when(condition)
                    .then(pl.lit(accepted_station.distance))
                    .otherwise(pl.col("distance_to_matched_station"))
                    .alias("distance_to_matched_station"),
                ]
            )

    def _create_columns_if_missing(self, data_holder: PolarsDataHolder) -> None:
        for col in self.columns_to_set:
            if col in data_holder.data.columns:
                continue
            self._log(f"Adding column {col}", level=adm_logger.DEBUG)
            self._add_empty_col(data_holder, col)


class PolarsAddStationInfoNew(PolarsTransformer):
    source_lat_column = "sample_latitude_dd"
    source_lon_column = "sample_longitude_dd"
    reported_station_col = "reported_station_name"

    columns_to_set = (
        "station_name",
        "station_id",
        "sample_location_id",
        "station_viss_eu_id",
        "distance_to_matched_station",
    )

    def __init__(
        self,
        *,
        case_sensitive: bool = False,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self._case_sensitive = case_sensitive
        self._stations = None

    @staticmethod
    def get_transformer_description() -> str:
        return (
            "Matches reported station names and geographic coordinates against "
            "the station database to identify the corresponding stations. "
            "Adds standardized station names, associated station identifiers, "
            "and the distance between the reported position and the matched "
            "station to the data."
        )

    def _transform(
        self,
        data_holder: PolarsDataHolder,
    ) -> OperatorsInfo | None:

        if not nodc_station:
            msg = (
                'Package "nodc_station" not found. '
                "You need to install this dependency if you want to use "
                "this transformer."
            )
            self._log(msg, level=adm_logger.WARNING)
            return get_single_operators_info(msg=msg, success=False)

        self._stations = nodc_station.get_station_object(
            data_holder.config,
            case_sensitive=self._case_sensitive,
        )

        self._create_columns_if_missing(data_holder)

        # Find matching stations for all unique station combinations.
        station_matches = self._get_station_matches(data_holder.data)

        if station_matches.is_empty():
            return

        # Add matched station information to the original DataFrame.
        data_holder.data = self._add_station_information(
            data_holder.data,
            station_matches,
        )

    def _get_station_matches(
        self,
        data: pl.DataFrame,
    ) -> pl.DataFrame:

        station_matches = []

        station_groups = data.group_by(
            [
                self.source_lat_column,
                self.source_lon_column,
                self.reported_station_col,
            ]
        )

        for (lat_str, lon_str, reported_station), df in station_groups:
            # Validate coordinates.
            if (
                lat_str is None
                or lon_str is None
                or not str(lat_str).strip()
                or not str(lon_str).strip()
            ):
                self._log_missing_coordinates(df)
                continue

            try:
                lat = float(lat_str)
                lon = float(lon_str)
            except (TypeError, ValueError):
                self._log(
                    f"Invalid coordinates: {lat_str}, {lon_str}",
                    level=adm_logger.WARNING,
                )
                continue

            if not (-90 <= lat <= 90 and -180 <= lon <= 180):
                self._log(
                    f"Coordinates outside valid ranges: {lat}, {lon}",
                    level=adm_logger.WARNING,
                )
                continue

            accepted_station = self._get_accepted_station(
                reported_station,
                lat,
                lon,
            )

            if accepted_station is None:
                continue

            station_matches.append(
                {
                    self.source_lat_column: lat_str,
                    self.source_lon_column: lon_str,
                    self.reported_station_col: reported_station,
                    "station_name": accepted_station.station,
                    "station_id": accepted_station.reg_id_group,
                    "sample_location_id": accepted_station.reg_id,
                    "station_viss_eu_id": accepted_station.eu_cd,
                    "distance_to_matched_station": accepted_station.distance,
                }
            )

        if not station_matches:
            return pl.DataFrame()

        return pl.DataFrame(station_matches)

    def _get_accepted_station(
        self,
        reported_station: str,
        lat: float,
        lon: float,
    ):

        matching_stations = self._stations.get_matching_stations(
            name=reported_station,
            lat_dd=lat,
            lon_dd=lon,
        )

        if not matching_stations:
            self._log(
                f"No matching station found for station {reported_station} "
                f"at position {lat}:{lon}",
                level=adm_logger.WARNING,
            )
            return None

        accepted_station = matching_stations.get_accepted_station()

        if accepted_station is None:
            self._log_unaccepted_station(
                matching_stations,
                reported_station,
                lat,
                lon,
            )
            return None

        if reported_station != accepted_station.station:
            self._log(
                f"Station name translated: "
                f"{reported_station} -> {accepted_station.station}",
                level=adm_logger.INFO,
            )

        return accepted_station

    def _log_missing_coordinates(self, df: pl.DataFrame) -> None:

        rows = sorted(set(df["row_number"].to_list()))

        self._log(
            adm_logger.feedback.missing_position(rows=rows),
            level=adm_logger.ERROR,
            purpose=adm_logger.FEEDBACK,
        )

        self._log(
            (f"Missing {self.source_lat_column} and/or {self.source_lon_column}"),
            row_numbers=rows,
            level=adm_logger.ERROR,
        )

    def _log_unaccepted_station(
        self,
        matching_stations,
        reported_station: str,
        lat: float,
        lon: float,
    ) -> None:

        msg = (
            f"No accepted station found for station {reported_station} "
            f"at position {lat}:{lon}."
        )

        closest_station = matching_stations.get_closest_station()

        if closest_station:
            msg += (
                f" Closest station is {closest_station.station} "
                f"({closest_station.distance:,.0f} m)."
            )

        synonym_station = matching_stations.get_accepted_station_by_name_only()

        if synonym_station:
            msg += (
                f" Synonym matches station {synonym_station.station} "
                f"({synonym_station.distance:,.0f} m)."
            )

        self._log(msg, level=adm_logger.WARNING)

    def _add_station_information(
        self,
        data: pl.DataFrame,
        station_matches: pl.DataFrame,
    ) -> pl.DataFrame:

        return (
            data.join(
                station_matches,
                on=[
                    self.source_lat_column,
                    self.source_lon_column,
                    self.reported_station_col,
                ],
                how="left",
                suffix="_matched",
            )
            .with_columns(
                [
                    pl.coalesce([pl.col(f"{col}_matched"), pl.col(col)]).alias(col)
                    for col in self.columns_to_set
                ]
            )
            .drop([f"{col}_matched" for col in self.columns_to_set])
        )

    def _create_columns_if_missing(
        self,
        data_holder: PolarsDataHolder,
    ) -> None:

        for col in self.columns_to_set:
            if col in data_holder.data.columns:
                continue

            self._log(
                f"Adding column {col}",
                level=adm_logger.DEBUG,
            )
            self._add_empty_col(data_holder, col)
