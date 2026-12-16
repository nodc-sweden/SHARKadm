import datetime
import re

import polars as pl

from ..data import PolarsDataHolder
from ..sharkadm_logger import adm_logger
from .base import PolarsTransformer

DATETIME_FORMATS = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d")


class PolarsAddSampleTime(PolarsTransformer):
    invalid_data_types = ("harbourseal",)
    source_col = "visit_time"
    col_to_set = "sample_time"

    @staticmethod
    def get_transformer_description() -> str:
        return (
            f"Adding {PolarsAddSampleTime.col_to_set} "
            f"from {PolarsAddSampleTime.source_col} if missing"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        if self.col_to_set not in data_holder.data.columns:
            data_holder.data = data_holder.data.with_columns(
                pl.lit("").alias(self.col_to_set)
            )
        if self.source_col not in data_holder.data.columns:
            return
        if self.col_to_set in data_holder.data:
            has_no_sample_date = data_holder.data[self.col_to_set].str.strip_chars() == ""
            data_holder.data = data_holder.data.with_columns(
                pl.when(has_no_sample_date)
                .then(pl.col(self.source_col))
                .otherwise(pl.col(self.col_to_set))
                .alias(self.col_to_set)
            )
        else:
            data_holder.data = data_holder.data.with_columns(
                pl.col(self.source_col).alias(self.col_to_set)
            )


class PolarsAddSampleDate(PolarsTransformer):
    source_col = "visit_date"
    col_to_set = "sample_date"

    @staticmethod
    def get_transformer_description() -> str:
        return (
            f"Adding {PolarsAddSampleDate.col_to_set} "
            f"from {PolarsAddSampleDate.source_col} if missing"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        if self.col_to_set in data_holder.data:
            data_holder.data = data_holder.data.with_columns(
                pl.col(self.col_to_set).alias(f"reported_{self.col_to_set}")
            )
            if self.source_col in data_holder.data:
                has_no_sample_date = (
                    data_holder.data[self.col_to_set].str.strip_chars() == ""
                )
                data_holder.data = data_holder.data.with_columns(
                    pl.when(has_no_sample_date)
                    .then(pl.col(self.source_col))
                    .otherwise(pl.col(self.col_to_set))
                    .alias(self.col_to_set)
                )
        else:
            data_holder.data = data_holder.data.with_columns(
                pl.col(self.source_col).alias(self.col_to_set)
            )


class PolarsAddVisitDate(PolarsTransformer):
    source_col = "sample_date"
    col_to_set = "visit_date"

    @staticmethod
    def get_transformer_description() -> str:
        return (
            f"Adding {PolarsAddSampleDate.col_to_set} "
            f"from {PolarsAddSampleDate.source_col} if missing"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        if self.col_to_set in data_holder.data:
            data_holder.data = data_holder.data.with_columns(
                pl.col(self.col_to_set).alias(f"reported_{self.col_to_set}")
            )
            if self.source_col in data_holder.data:
                has_no_sample_date = (
                    data_holder.data[self.col_to_set].str.strip_chars() == ""
                )
                data_holder.data = data_holder.data.with_columns(
                    pl.when(has_no_sample_date)
                    .then(pl.col(self.source_col))
                    .otherwise(pl.col(self.col_to_set))
                    .alias(self.col_to_set)
                )
        else:
            data_holder.data = data_holder.data.with_columns(
                pl.col(self.source_col).alias(self.col_to_set)
            )


class PolarsAddDatetime(PolarsTransformer):
    date_source_column: str = "sample_date"
    time_source_column: str = "sample_time"

    def __init__(
        self,
        date_source_column: str | None = None,
        time_source_column: str | None = None,
        strict: bool = True,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.date_source_column = date_source_column or self.date_source_column
        self.time_source_column = time_source_column or self.time_source_column
        self.strict = strict

    @staticmethod
    def get_transformer_description() -> str:
        return (
            f"Adds column datetime. Date and time is taken "
            f"from {PolarsAddDatetime.date_source_column} "
            f"and {PolarsAddDatetime.time_source_column}, if no other columns are given"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        data_holder.data = data_holder.data.with_columns(
            datetime_str=pl.col(self.date_source_column)
        )
        if self.time_source_column in data_holder.data.columns:
            data_holder.data = data_holder.data.with_columns(
                pl.concat_str(
                    [
                        pl.col("datetime_str").str.slice(0, 10).str.strip_chars(),
                        pl.col(self.time_source_column).str.strip_chars(),
                    ],
                    separator=" ",
                )
                .str.strip_chars()
                .alias("datetime_str")
            )
        data_holder.data = data_holder.data.with_columns(
            datetime=pl.col("datetime_str").str.to_datetime(strict=self.strict)
        )


class PolarsAddReportedDates(PolarsTransformer):
    source_columns = ("visit_date", "sample_date")
    reported_col_prefix = "reported"

    @staticmethod
    def get_transformer_description() -> str:
        rep_cols = [
            f"{PolarsAddReportedDates.reported_col_prefix}_{item}"
            for item in PolarsAddReportedDates.source_columns
        ]
        return (
            f"Copies columns {PolarsAddReportedDates.source_columns} "
            f"to columns {rep_cols}"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        for source_col in self.source_columns:
            if source_col not in data_holder.data.columns:
                self._log(f"Missing column: {source_col}", level=adm_logger.WARNING)
                continue
            target_col = f"{self.reported_col_prefix}_{source_col}"
            if target_col in data_holder.data.columns:
                self._log(
                    f"Column already present. Will do nothing: {target_col}",
                    level=adm_logger.DEBUG,
                )
                continue

            data_holder.data = data_holder.data.with_columns(
                [pl.col(source_col).alias(target_col)]
            )
            self._log(
                f"Column {target_col} set from source column {source_col}",
                level=adm_logger.DEBUG,
            )


class PolarsAddReportedTimes(PolarsTransformer):
    source_columns = ("visit_time", "sample_time")
    reported_col_prefix = "reported"

    @staticmethod
    def get_transformer_description() -> str:
        rep_cols = [
            f"{PolarsAddReportedDates.reported_col_prefix}_{item}"
            for item in PolarsAddReportedDates.source_columns
        ]
        return (
            f"Copies columns {PolarsAddReportedDates.source_columns} "
            f"to columns {rep_cols}"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        for source_col in self.source_columns:
            if source_col not in data_holder.data.columns:
                self._log(f"Missing column: {source_col}", level=adm_logger.WARNING)
                continue
            target_col = f"{self.reported_col_prefix}_{source_col}"
            if target_col in data_holder.data.columns:
                self._log(
                    f"Column already present. Will do nothing: {target_col}",
                    level=adm_logger.DEBUG,
                )
                continue

            data_holder.data = data_holder.data.with_columns(
                [pl.col(source_col).alias(target_col)]
            )
            self._log(
                f"Column {target_col} set from source column {source_col}",
                level=adm_logger.DEBUG,
            )


class PolarsCreateFakeFullDates(PolarsTransformer):
    shark_comment_column = "shark_comment"
    mandatory_col_prefix = "reported"
    source_columns = ("visit_date", "sample_date")
    date_format = "%Y-%m-%d"

    @staticmethod
    def get_transformer_description() -> str:
        return (
            f"Creates fake date in columns {PolarsCreateFakeFullDates.source_columns} "
            f"if incomplete. Sets first date in month or year depending of precision"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        if self.shark_comment_column not in data_holder.data.columns:
            self._add_empty_col(data_holder, self.shark_comment_column)

        for source_col in self.source_columns:
            if source_col not in data_holder.data.columns:
                self._log(
                    f"Could not transform {self.__class__.__name__}. "
                    f"Missing column {source_col}",
                    level=adm_logger.INFO,
                )
                continue
            mandatory_col = f"{self.mandatory_col_prefix}_{source_col}"
            if mandatory_col not in data_holder.data.columns:
                self._log(
                    f"Could not transform {self.__class__.__name__}. "
                    f"Missing column {mandatory_col}",
                    level=adm_logger.INFO,
                )
                continue
            for date_str in set(data_holder.data[source_col]):
                date_str = date_str.strip()
                try:
                    datetime.datetime.strptime(date_str, self.date_format)
                    # All is good
                except ValueError:
                    new_date_str = None
                    if len(date_str) == 4:
                        # Probably only year
                        self._log(
                            f"{source_col} is {date_str}. Will be handled as <YEAR>. "
                            f"First day of year will be set!",
                            level=adm_logger.WARNING,
                        )
                        new_date_str = f"{date_str}-01-01"
                    elif len(date_str) == 6:
                        # Probably only year
                        self._log(
                            f"{source_col} is {date_str}. Will be handled as "
                            f"<YEAR><MONTH>. "
                            f"First day of month in that year will be set!",
                            level=adm_logger.WARNING,
                        )
                        new_date_str = f"{date_str[:4]}-{date_str[4:]}-01"
                    else:
                        date_parts = date_str.split("-")
                        if len(date_parts) == 2:
                            self._log(
                                f"{source_col} is {date_str}. Will be handled as "
                                f"<YEAR>-<MONTH>. "
                                f"First day of month in that year will be set!",
                                level=adm_logger.WARNING,
                            )
                            new_date_str = f"{date_parts[0]}-{date_parts[1]}-01"

                    # index = data_holder.data[source_col].str.strip() == date_str

                    if new_date_str is None:
                        comment_str = f'Unable to interpret {source_col} "{date_str}"'
                        self._log(comment_str, level=adm_logger.ERROR)
                    else:
                        data_holder.data = data_holder.data.with_columns(
                            pl.when(pl.col(source_col).str.strip_chars() == date_str)
                            .then(pl.lit(new_date_str))
                            .otherwise(pl.col(source_col))
                            .alias(source_col)
                        )

                        # data_holder.data.loc[index, source_col] = new_date_str
                        comment_str = (
                            f"Fake {source_col} set from {date_str} to {new_date_str}"
                        )

                    data_holder.data = data_holder.data.with_columns(
                        pl.when(pl.col(source_col).str.strip_chars() == date_str)
                        .then(
                            pl.concat_str(
                                [pl.col(self.shark_comment_column), pl.lit(comment_str)],
                                separator="; ",
                            )
                        )
                        .otherwise(pl.col(self.shark_comment_column))
                        .alias(self.shark_comment_column)
                    )


class PolarsFixDateFormat(PolarsTransformer):
    dates_to_check = ("sample_date", "visit_date", "analysis_date", "observation_date")

    from_format = "%Y%m%d"
    to_format = "%Y-%m-%d"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.mapping = {}

    @staticmethod
    def get_transformer_description() -> str:
        return (
            f"Changes date format from {PolarsFixDateFormat.from_format} "
            f"to {PolarsFixDateFormat.to_format}"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        for col in self.dates_to_check:
            if col not in data_holder.data:
                continue

            data = data_holder.data.filter(pl.col(col) != pl.col(col).str.strip_chars())
            if data.height:
                for (val,), df in data.group_by(col):
                    self._log(
                        f"Stripping date value '{val}' ({df.height} places)",
                        level=adm_logger.INFO,
                    )
                data_holder.data = data_holder.data.with_columns(
                    pl.col(col).str.strip_chars()
                )

            boolean = data_holder.data[col].str.find(pattern=r"^\d{8}$").is_not_null()
            if boolean.any():
                data_holder.data = data_holder.data.with_columns(
                    pl.col(col).str.to_date("%Y%m%d").dt.strftime("%Y-%m-%d").alias(col)
                )
                self._log(
                    f"Converting date format from %Y%m%d to %Y-%m-%d in column {col} "
                    f"({boolean.sum()} places)",
                    level=adm_logger.INFO,
                )

            boolean = (
                data_holder.data[col].str.find(pattern=r"^\d{4}-\d{2}-\d{2}$").is_null()
            )
            if not boolean.any():
                continue

            unique_values = set(data_holder.data.filter(boolean)[col])
            try:
                unique_values = sorted(unique_values)
            except TypeError:
                pass
            self._log(
                f"Could not convert the following dates in column {col}: "
                f"{', '.join(unique_values)}",
                level=adm_logger.ERROR,
            )


class PolarsFixTimeFormat(PolarsTransformer):
    time_cols = ("sample_time", "visit_time", "sample_endtime")

    @staticmethod
    def get_transformer_description() -> str:
        cols_str = ", ".join(PolarsFixTimeFormat.time_cols)
        return f"Reformat time values in columns: {cols_str}"

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        for col in self.time_cols:
            if col not in data_holder.data.columns:
                continue

            data = data_holder.data.filter(pl.col(col) != pl.col(col).str.strip_chars())
            if data.height:
                for (val,), df in data.group_by(col):
                    self._log(
                        f"Stripping time value '{val}' ({df.height} places)",
                        level=adm_logger.INFO,
                    )
                data_holder.data = data_holder.data.with_columns(
                    pl.col(col).str.strip_chars()
                )

            t_boolean = (
                data_holder.data[col].str.find(pattern=r"^\d{2}:\d{2}:\d{2}$").is_null()
            )
            if not t_boolean.any():
                self._log(
                    f"All values in column {col} correct format HH:MM:SS",
                    level=adm_logger.DEBUG,
                )
                continue

            m_boolean = data_holder.data[col].str.find(pattern=r"^\d{2}:\d{2}$").is_null()
            if not m_boolean.any():
                self._log(
                    f"All values in column {col} correct format HH:MM",
                    level=adm_logger.DEBUG,
                )
                continue

            boolean = t_boolean & m_boolean

            self._left_pad_zeros(data_holder, col)

            unique_values = set(data_holder.data.filter(boolean)[col])
            for value in unique_values:
                if re.search(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", value):
                    new_value = value.split()[-1]
                    self._log(
                        f"Strange formatting found in column {col}: {value}. "
                        f"Translating value to: {new_value}"
                    )
                    self._set_new_value(data_holder, col, value, new_value)
                elif "." in value:
                    h, m = value.split(".")
                    new_value = f"{h.zfill(2)}:{m.zfill(2)}"
                    if self._is_valid_value(new_value):
                        self._set_new_value(data_holder, col, value, new_value)
                    else:
                        self._log(
                            f"Cant handle time format {value} in column {col}",
                            level=adm_logger.ERROR,
                        )
                elif ":" in value:
                    h, m = value.split(":")
                    new_value = f"{h.zfill(2)}:{m.zfill(2)}"
                    if self._is_valid_value(new_value):
                        self._set_new_value(data_holder, col, value, new_value)
                    else:
                        self._log(
                            f"Cant handle time format {value} in column {col}",
                            level=adm_logger.ERROR,
                        )

                elif len(value) == 4:
                    new_value = f"{value[:2]}:{value[2:]}"
                    if self._is_valid_value(new_value):
                        self._set_new_value(data_holder, col, value, new_value)
                    else:
                        self._log(
                            f"Cant handle time format {value} in column {col}",
                            level=adm_logger.ERROR,
                        )

    def _left_pad_zeros(self, data_holder: PolarsDataHolder, col: str) -> None:
        # Leftpad values with zeros if only numbers
        nr_filter = pl.col(col).str.find(pattern=r"^\d{2,3}$").is_not_null()
        df = data_holder.data.filter(nr_filter)
        if df.height:
            self._log(
                f"Padding zeros to {col} ({df.height} places)",
                level=adm_logger.INFO,
            )
        data_holder.data = data_holder.data.with_columns(
            pl.when(nr_filter)
            .then(pl.col(col).str.pad_start(4, "0"))
            .otherwise(pl.col(col))
            .alias(col)
        )

    def _set_new_value(
        self,
        data_holder: PolarsDataHolder,
        col: str,
        current_value: str,
        new_value: str,
    ):
        b = data_holder.data[col] == current_value
        self._log(
            f"Converting date {current_value} to {new_value} in column {col} "
            f"({b.sum()} places)",
            level=adm_logger.INFO,
        )
        data_holder.data = data_holder.data.with_columns(
            pl.when(pl.col(col) == current_value)
            .then(pl.lit(new_value))
            .otherwise(pl.col(col))
            .alias(col)
        )

    def _is_valid_value(self, value: str) -> bool | None:
        for pat in [r"^\d{2}:\d{2}:\d{2}$", r"^\d{2}:\d{2}$"]:
            if re.search(pat, value):
                return True


class PolarsAddVisitDateFromObservationDate(PolarsTransformer):
    valid_data_types = ("HarbourPorpoise",)
    valid_data_holders = ("ZipArchiveDataHolder",)
    source_col = "observation_date"
    col_to_set = "visit_date"

    @staticmethod
    def get_transformer_description() -> str:
        return (
            f"Sets {PolarsAddVisitDateFromObservationDate.col_to_set} "
            f"from {PolarsAddVisitDateFromObservationDate.source_col}"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        if self.source_col not in data_holder.data:
            self._log(
                f"Source column {self.source_col} not found", level=adm_logger.DEBUG
            )
            return
        data_holder.data = data_holder.data.with_columns(
            pl.col(self.source_col).alias(self.col_to_set)
        )
        self._log(
            f"Column {self.col_to_set} set from source column {self.source_col}",
            level=adm_logger.DEBUG,
        )


class PolarsAddMonth(PolarsTransformer):
    month_columns = ("sample_month", "visit_month")

    @staticmethod
    def get_transformer_description() -> str:
        return (
            "Adds month column to data. Month is taken from the datetime column "
            "and will overwrite old values"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        if "datetime" not in data_holder.data.columns:
            self._log("Missing column: datetime", level=adm_logger.WARNING)
            return
        for col in self.month_columns:
            data_holder.data = data_holder.data.with_columns(
                pl.col("datetime").dt.month().cast(str).str.zfill(2).alias(col)
            )


class PolarsAddCurrentDate(PolarsTransformer):
    col_to_set: str = "current_date"

    def __init__(
        self,
        col_to_set: str = "",
        **kwargs,
    ):
        self.col_to_set: str = col_to_set or self.col_to_set
        super().__init__(**kwargs)

    @staticmethod
    def get_transformer_description() -> str:
        return (
            f"Adds current date to given column name. "
            f"Default is {PolarsAddCurrentDate.col_to_set}. Option to change via"
            f"col_to_set"
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        data_holder.data = data_holder.data.with_columns(
            pl.lit(datetime.datetime.now().strftime("%Y-%m-%d")).alias(self.col_to_set)
        )


class PolarsAddVisitYear(PolarsTransformer):
    col_to_set: str = "visit_year"

    @staticmethod
    def get_transformer_description() -> str:
        return (
            "Add column visit_year, year is fetched from column datetime. "
            "Transform is not applied if visit_year already exists."
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        if "visit_year" in data_holder.data.columns:
            self._log(
                f"Column already present. Will do nothing: {self.col_to_set}",
                level=adm_logger.DEBUG,
            )
            return

        if "datetime" not in data_holder.data.columns:
            self._log(
                "Missing column: datetime: visit_year will not be set.",
                level=adm_logger.WARNING,
            )
            return

        data_holder.data = data_holder.data.with_columns(
            pl.col("datetime").dt.year().cast(str).alias(self.col_to_set)
        )
