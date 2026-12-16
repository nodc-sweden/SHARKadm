import polars as pl

from sharkadm import config

from ..data.data_holder import PolarsDataHolder
from .base import PolarsTransformer


class PolarsMaprParameterColumn(PolarsTransformer):
    valid_data_structures = ("row",)

    def __init__(self, map_to=None, **kwargs):
        self._map_to = map_to
        super().__init__(**kwargs)

    @staticmethod
    def get_transformer_description() -> str:
        return "Maps parameter column using export_mapper"

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        mapper = config.get_export_mapper(data_holder.config, self._map_to)
        data_holder.data = data_holder.data.with_columns(
            parameter=pl.col("parameter").replace(mapper)
        )
