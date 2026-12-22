import polars as pl

from sharkadm.sharkadm_logger import adm_logger

from ..data import PolarsDataHolder
from .base import PolarsTransformer


class FakeAddPressureFromDepth(PolarsTransformer):
    valid_data_holders = ("LimsDataHolder",)

    @staticmethod
    def get_transformer_description() -> str:
        return "Adds pressure = depth to lims data"

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        data_holder.data = data_holder.data.with_columns(
            pl.col("DEPH").alias("PRES"),
            pl.col("Q_DEPH").alias("Q_PRES"),
        )


class FakeAddCTDtagToColumns(PolarsTransformer):
    valid_data_holders = ("LimsDataHolder",)

    @staticmethod
    def get_transformer_description() -> str:
        return (
            "Adds _CTD to all parameter columns. This is so that data can be compatible "
            "with the cdtvis bokeh visualization."
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        new_column = []
        for col in data_holder.data.columns:
            if "CTD" in col:
                new_column.append(col)
                continue
            if col.startswith(("Q_", "Q0_")) or f"Q_{col}" in data_holder.data.columns:
                new_column.append(f"{col}_CTD")
            else:
                new_column.append(col)
        data_holder.data.columns = new_column


class FakeSetEmptyPositions(PolarsTransformer):
    valid_data_types = ("greyseal",)
    lat_col_to_set = "reported_latitude"
    lon_col_to_set = "reported_longitude"
    default_lat = "0.00000"
    default_lon = "0.00000"

    def __init__(
        self, lat_to_set: str | None = None, lon_to_set: str | None = None, **kwargs
    ):
        super().__init__(**kwargs)
        self._lat_to_set: str | None = lat_to_set
        self._lon_to_set: str | None = lon_to_set

    @staticmethod
    def get_transformer_description() -> str:
        return (
            f"Sets missing (empty) {FakeSetEmptyPositions.lat_col_to_set} and "
            f"{FakeSetEmptyPositions.lon_col_to_set} to given value. "
            f"default is ({FakeSetEmptyPositions.default_lat}, "
            f"{FakeSetEmptyPositions.default_lon})"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        nr_missing_lat = len(data_holder.data.filter(pl.col(self.lat_col_to_set) == ""))
        if nr_missing_lat:
            data_holder.data = data_holder.data.with_columns(
                pl.when(pl.col(self.lat_col_to_set) == "")
                .then(pl.lit(self._lat_to_set or self.default_lat))
                .otherwise(pl.col(self.lat_col_to_set))
                .alias(self.lat_col_to_set)
            )
            self._log(
                f"Setting missing {self.lat_col_to_set} to "
                f"{self._lat_to_set or self.default_lat} ({nr_missing_lat} "
                f"places)",
                level=adm_logger.INFO,
            )
        nr_missing_lon = len(data_holder.data.filter(pl.col(self.lon_col_to_set) == ""))
        if nr_missing_lon:
            data_holder.data = data_holder.data.with_columns(
                pl.when(pl.col(self.lon_col_to_set) == "")
                .then(pl.lit(self._lon_to_set or self.default_lon))
                .otherwise(pl.col(self.lon_col_to_set))
                .alias(self.lon_col_to_set)
            )
            self._log(
                f"Setting missing {self.lon_col_to_set} to "
                f"{self._lon_to_set or self.default_lon} ({nr_missing_lat} "
                f"places)",
                level=adm_logger.INFO,
            )
