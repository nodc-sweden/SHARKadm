import polars as pl

from ..data import PolarsDataHolder
from .base import PolarsTransformer


class PolarsLongToWide(PolarsTransformer):
    valid_data_formats = "row"

    @staticmethod
    def get_transformer_description() -> str:
        return "Transposes data from row data to column data"

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        df = data_holder.data
        self._metadata_columns = []

        df2 = data_holder.data.select(
            ["row_number", "parameter", "value", "quality_flag", "unit"]
        ).pivot(
            index="row_number",
            columns="parameter",
            values=["value", "quality_flag", "unit"],
        )

        rename_dict = {
            col: col.replace("value_", "COPY_VARIABLE.")
            for col in df2.columns
            if "value" in col
        }
        df2 = df2.rename(rename_dict)

        rename_dict = {
            col: col.replace("quality_flag_", "QFLAG.")
            for col in df2.columns
            if "quality_flag" in col
        }
        df2 = df2.rename(rename_dict)

        unit_mapping = dict(zip(data_holder.data["parameter"], data_holder.data["unit"]))

        rename_dict = {}

        for col in df2.columns:
            if col.startswith("COPY_VARIABLE."):
                parameter = col.replace("COPY_VARIABLE.", "")
                unit = unit_mapping.get(parameter, "")
                new_col_name = f"{col}.{unit}"
                rename_dict[col] = new_col_name

        df2 = df2.rename(rename_dict)

        df2 = df2.select([col for col in df2.columns if "unit" not in col.lower()])

        not_meta_columns = [
            "row_number",
            "parameter",
            "value",
            "quality_flag",
            "unit",
            "reported_parameter",
            "reported_value",
            "reported_quality_flag",
            "reported_unit",
        ]

        _metadata_columns = [col for col in df.columns if col not in not_meta_columns]

        df_filtered = df.select(
            ["row_number"] + [col for col in _metadata_columns if col in df.columns]
        )
        df3 = df_filtered.join(df2, on="row_number", how="left")
        df3 = df3.group_by("row_number").first()
        df3 = df3.with_columns(pl.col("row_number").cast(pl.Int64))
        df3 = df3.sort("row_number")
        df3 = df3.select([col for col in df3.columns if "_right" not in col.lower()])

        data_holder.data = df3
