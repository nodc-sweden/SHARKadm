import polars as pl

from sharkadm.sharkadm_logger import adm_logger

from ..data import PolarsDataHolder
from .base import PolarsTransformer


class PolarsReplaceNanWithNone(PolarsTransformer):
    @staticmethod
    def get_transformer_description() -> str:
        return "Replaces all nan values in data with None"

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        if not data_holder.data.is_empty():
            data_holder.data = data_holder.data.fill_nan(None)
        else:
            adm_logger.log_transformation(
                "No data in data holder", level=adm_logger.WARNING
            )


class PolarsReplaceQuotationMarksInAllValues(PolarsTransformer):
    @staticmethod
    def get_transformer_description() -> str:
        return "Strips all values in data"

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        data_holder.data = data_holder.data.with_columns(
            pl.col(pl.Utf8).str.replace_all('"', "", literal=True)
        )
