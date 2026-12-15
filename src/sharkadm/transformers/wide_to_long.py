import polars as pl

from sharkadm import event
from sharkadm.sharkadm_logger import adm_logger
from sharkadm.sharkadm_operator import (
    OperatorInfo,
)
from sharkadm.utils import matching_strings

from ..data.data_holder import PolarsDataHolder
from .base import PolarsTransformer


class PolarsWideToLong(PolarsTransformer):
    valid_data_structures = ("column",)
    # invalid_data_holders = ("ZoobenthosBedaArchiveDataHolder",)

    def __init__(
        self,
        ignore_containing: str | list[str] | None = None,
        column_name_parameter: str = "parameter",
        column_name_value: str = "value",
        column_name_qf: str = "quality_flag",
        column_name_unit: str = "unit",
        keep_empty_rows: bool = False,
        remove_parameter_columns: bool = False,
        **kwargs,
    ):
        # ignore_containing can be regex
        super().__init__(**kwargs)

        self._ignore_containing = ignore_containing or []
        if isinstance(self._ignore_containing, str):
            self._ignore_containing = [self._ignore_containing]

        self._column_name_parameter = column_name_parameter
        self._column_name_value = column_name_value
        self._column_name_qf = column_name_qf
        self._column_name_unit = column_name_unit
        self._keep_empty_rows = keep_empty_rows
        self._remove_parameter_columns = remove_parameter_columns

        self._metadata_columns = []
        self._data_columns = []
        self._qf_col_mapping = {}

    @staticmethod
    def get_transformer_description() -> str:
        return "Transposes data from column data to row data"

    def _transform(self, data_holder: PolarsDataHolder) -> OperatorInfo:
        self._qf_prefix = data_holder.qf_column_prefixes
        self._metadata_columns = []
        self._data_columns = []
        self._qf_col_mapping = {}
        if self._column_name_parameter in data_holder.columns:
            msg = (
                "Could not transform to row format. "
                "Column {self._column_name_parameter} already in data"
            )
            self._log(
                msg,
                level=adm_logger.WARNING,
            )
            return OperatorInfo(operator=self, success=False, msg=msg)
        # info = self._check_possibility_to_perform_wide_to_long(data_holder)
        # if not info.success:
        #     return info

        if self._add_single_parameter(data_holder):
            self._add_reported_columns(data_holder)
            data_holder.data_structure = "row"
            return OperatorInfo(operator=self)

        self._save_metadata_columns(data_holder.data)
        self._save_data_columns(data_holder.data)
        if not self._data_columns:
            msg = (
                "Could not transform to row format. "
                "No data columns with prefix COPY_VARIABLE found."
            )
            self._log(
                msg,
                level=adm_logger.WARNING,
            )
            return OperatorInfo(operator=self, success=False, msg=msg)
        print(f"{self._data_columns=}")
        if self._column_name_qf in data_holder.data.columns:
            data_holder.data = self._get_transposed_data_qflag_column_exists(
                data_holder.data
            )
            print("if")
        else:
            data_holder.data = self._get_transposed_data(data_holder.data)
            print("else")
        self._add_reported_columns(data_holder)
        data_holder.data_structure = "row"

        if self._remove_parameter_columns:
            self._cleanup(data_holder)

        return OperatorInfo(operator=self)

    def _save_metadata_columns(self, df: pl.DataFrame) -> None:
        for col in df.columns:
            if col == "quality_flag":
                continue
            # if 'COPY_VARIABLE' in col:
            #     continue
            if self._ignore(col):
                if not self._associated_qf_col(col, df):
                    self._metadata_columns.append(col)
                    continue
            if self._is_qf_col(col):
                continue
            if self._associated_qf_col(col, df):
                continue
            self._metadata_columns.append(col)

    def _save_data_columns(self, df: pl.DataFrame) -> None:
        for original_col in df.columns:
            col = original_col
            if "COPY_VARIABLE" in original_col:
                col = col.split(".")[1]
            qcol = self._associated_qf_col(col, df)
            if not qcol and "COPY_VARIABLE" not in original_col:
                continue
            if self._ignore(col):
                continue
            self._data_columns.append(original_col)
            self._qf_col_mapping[original_col] = qcol
            self._qf_col_mapping[col] = qcol

    def _ignore(self, col: str) -> bool:
        if matching_strings.get_matching_strings([col], self._ignore_containing):
            return True
        return False

    def _is_qf_col(self, col: str) -> bool:
        for prefix in self._qf_prefix:
            if col.startswith(prefix):
                return True
        return False

    def _associated_qf_col(self, col: str, df: pl.DataFrame) -> str:
        for prefix in self._qf_prefix:
            qcol = f"{prefix}{col}"
            if qcol in df.columns:
                return qcol
        return ""

    def _check_possibility_to_perform_wide_to_long(
        self, data_holder: PolarsDataHolder
    ) -> OperatorInfo:
        parameters = [col for col in data_holder.data.columns if "COPY_VARIABLE" in col]
        if len(parameters) > 1:
            if "quality_flag" in data_holder.data.columns:
                msg = (
                    "There are several parameter columns in data and already a "
                    "quality_flag column. No solution found for this..."
                    "WideToLong not performed"
                )
                self._log(
                    msg,
                    level=adm_logger.WARNING,
                )
                return OperatorInfo(operator=self, success=False, msg=msg)
            return OperatorInfo(operator=self)
        return OperatorInfo(operator=self)

    def _add_single_parameter(self, data_holder: PolarsDataHolder) -> bool:
        """Handle single parameters without matching quality flags.

        This is a special-case path for datasets that contain exactly one
        data parameter (COPY_VARIABLE) field, but do not follow the usual
        wide-format pattern where each parameter has a matching quality-flag column.
        In that case, the column is reshaped directly into long format by renaming
        the value column to "value" and adding "parameter" and "unit"
        columns.

        Returns:
            bool: True if the special single-parameter shortcut was applied.
            False if the data should continue through the normal wide-to-long
            logic instead.
        """
        parameters = [col for col in data_holder.data.columns if "COPY_VARIABLE" in col]
        if len(parameters) != 1:
            return False

        parameter = parameters[0]
        param_name = self._get_parameter_name_from_parameter(parameter)

        # If the normal wide layout exists for this single parameter, do not use
        # the shortcut path.
        if self._associated_qf_col(param_name, data_holder.data):
            return False

        if "quality_flag" not in data_holder.data.columns:
            msg = (
                f"No quality_flag column found in data when transposing "
                f"{parameters[0]} to the parameter column"
            )
            self._log(
                msg,
                level=adm_logger.WARNING,
            )
        msg = f"Transposing data with single parameter {parameters[0]}"
        self._log(
            msg,
            level=adm_logger.DEBUG,
        )
        par_parts = parameter.split(".")
        par = par_parts[-2]
        unit = par_parts[-1]
        data_holder.data = data_holder.data.rename({parameter: "value"})
        data_holder.data = data_holder.data.with_columns(
            pl.lit(par).alias("parameter"),
            pl.lit(unit).alias("unit"),
        )
        if not self._keep_empty_rows:
            data_holder.data = data_holder.data.filter(pl.col("value") != "")
        return True

    def _get_parameter_mapper(self) -> dict[str, str]:
        return {
            col: self._get_parameter_name_from_parameter(col)
            for col in self._data_columns
        }

    def _get_unit_mapper(self) -> dict[str, str]:
        return {col: self._get_unit_from_parameter(col) for col in self._data_columns}

    def _get_transposed_data(self, df: pl.DataFrame) -> pl.DataFrame:
        msg = "Transposing data with individual quality flag columns"
        self._log(
            msg,
            level=adm_logger.DEBUG,
        )
        data = []
        len_df = len(df)

        par_mapper = self._get_parameter_mapper()
        unit_mapper = self._get_unit_mapper()

        for index, row in enumerate(df.iter_rows(named=True)):
            meta = [row[column] for column in self._metadata_columns]
            if not index % 1000:
                event.post_event(
                    "progress",
                    dict(total=len_df, current=index, title="Transposing data"),
                )
            for col in self._data_columns:
                q_col = self._qf_col_mapping.get(col)
                value = row[col]
                if not value and not self._keep_empty_rows:
                    continue
                par = par_mapper.get(col)
                # par = self._get_parameter_name_from_parameter(col)
                qf = row.get(q_col)
                if qf is None:
                    # self._log(
                    #     f'No quality_flag parameter ({q_col}) found for {par}',
                    #     level=adm_logger.WARNING
                    # )
                    qf = ""
                unit = unit_mapper.get(col)
                # unit = self._get_unit_from_parameter(col)
                new_row = [*meta, par, value, qf, unit]
                data.append(new_row)

        self.columns = [
            *self._metadata_columns,
            self._column_name_parameter,
            self._column_name_value,
            self._column_name_qf,
            self._column_name_unit,
        ]
        new_df = pl.DataFrame(
            data=data,
            schema=[
                *self._metadata_columns,
                self._column_name_parameter,
                self._column_name_value,
                self._column_name_qf,
                self._column_name_unit,
            ],
            orient="row",
        )
        return new_df

    def _get_transposed_data_qflag_column_exists(
        self, df: pl.DataFrame
    ) -> pl.DataFrame | None:
        if "quality_flag" not in df.columns:
            self._log(
                "Will not transpose data without quality_flag column. Use "
                "another method for this...",
                level=adm_logger.WARNING,
            )
            return None
        msg = "Transposing data with existing quality_flag column"
        self._log(
            msg,
            level=adm_logger.DEBUG,
        )
        data = []
        len_df = len(df)

        meta_columns = [*self._metadata_columns, "quality_flag"]
        par_mapper = self._get_parameter_mapper()
        unit_mapper = self._get_unit_mapper()

        for index, row in enumerate(df.iter_rows(named=True)):
            meta = [row[column] for column in meta_columns]
            if not index % 1000:
                event.post_event(
                    "progress",
                    dict(total=len_df, current=index, title="Transposing data"),
                )
            for col in self._data_columns:
                value = row[col]
                if not value and not self._keep_empty_rows:
                    continue
                par = par_mapper.get(col)
                unit = unit_mapper.get(col)
                # unit = self._get_unit_from_parameter(col)
                new_row = [*meta, par, value, unit]
                data.append(new_row)

        self.columns = [
            *meta_columns,
            self._column_name_parameter,
            self._column_name_value,
            # self._column_name_qf,
            self._column_name_unit,
        ]
        new_df = pl.DataFrame(
            data=data,
            schema=[
                *meta_columns,
                self._column_name_parameter,
                self._column_name_value,
                # self._column_name_qf,
                self._column_name_unit,
            ],
            orient="row",
        )
        return new_df

    def _cleanup(self, data_holder: PolarsDataHolder):
        keep_columns = [
            col for col in data_holder.data.columns if not col.startswith("COPY_VARIABLE")
        ]
        data_holder.data = data_holder.data[keep_columns]

    def _add_reported_columns(self, data_holder: PolarsDataHolder) -> None:
        cols_to_save = [
            "parameter",
            "value",
            "quality_flag",
            "unit",
        ]
        for col in cols_to_save:
            if col not in data_holder.data:
                continue
            data_holder.data = data_holder.data.with_columns(
                data_holder.data[col].alias(f"reported_{col}")
            )

    @staticmethod
    def _get_unit_from_parameter(par: str) -> str:
        if "." in par:
            return par.split(".")[-1]
        if "[" in par:
            return par.split("[")[-1].split("]")[0].strip()
        return ""

    @staticmethod
    def _get_parameter_name_from_parameter(par: str) -> str:
        if "." in par:
            return par.split(".")[1]
        if "[" in par:
            return par.split("[")[0].strip()
        return par
