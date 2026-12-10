import polars as pl

from ..data import PolarsDataHolder
from .base import PolarsTransformer


class PolarsLeftPadValues(PolarsTransformer):
    def __init__(
        self, apply_on_columns: list[str], nr: int = 7, char: str = "0", **kwargs
    ):
        super().__init__(**kwargs)
        self._apply_on_columns = apply_on_columns
        self._nr = nr
        self._char = char

    @staticmethod
    def get_transformer_description() -> str:
        return (
            "Pads values in specified columns to a given length "
            "by adding characters to the left."
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        data_holder.data = data_holder.data.with_columns(
            [
                pl.col(col).str.pad_start(self._nr, self._char).alias(col)
                for col in self._apply_on_columns
            ]
        )
