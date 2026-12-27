import os
import pathlib
import shutil
import tempfile
import weakref
from typing import Callable

import pandas as pd

from sharkadm import utils
from sharkadm.config.data_type import get_data_type_handler
from sharkadm.config.import_matrix import ImportMatrixConfig, ImportMatrixMapper
from sharkadm.data.archive import analyse_info, delivery_note, metadata, sampling_info
from sharkadm.data.data_holder import PolarsDataHolder
from sharkadm.data.data_source.base import PolarsDataFile
from sharkadm.data.data_source.txt_file import (
    CsvRowFormatPolarsDataFile,
)
from sharkadm.sharkadm_logger import adm_logger


class PolarsZipArchiveDataHolder(PolarsDataHolder):
    _data_format: str | None = None
    _data_structure = "row"
    _date_str_format = "%Y-%m-%d"

    def __init__(
        self,
        zip_archive_path: str | pathlib.Path | None = None,
        load_from_temp_folder: bool = False,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self._zip_archive_path = pathlib.Path(zip_archive_path)
        self._load_from_temp_folder = load_from_temp_folder

        self._data: pd.DataFrame = pd.DataFrame()
        self._dataset_name: str | None = None

        self._delivery_note: delivery_note.DeliveryNote | None = None
        self._sampling_info: sampling_info.SamplingInfo | None = None
        self._analyse_info: analyse_info.AnalyseInfo | None = None
        self._metadata: metadata.Metadata | None = None
        self._import_matrix: ImportMatrixConfig | None = None
        self._import_matrix_mapper: ImportMatrixMapper | None = None
        # self._data_type_mapper = get_data_type_mapper()

        self._data_sources = {}

        self._initiate()
        self._unzip_archive()
        self._load_delivery_note()
        self._load_sampling_info()
        self._load_analyse_info()
        self._load_metadata()
        self._load_data()

    @staticmethod
    def get_data_holder_description() -> str:
        return """Holds data from an archive"""

    def _initiate(self) -> None:
        self._dataset_name = self.zip_archive_path.stem
        self._data_type_obj = get_data_type_handler(self.config).get_data_type_obj(
            self.zip_archive_path.stem.split("_")[1]
        )
        # self._data_type = self.zip_archive_path.stem.split("_")[1]
        # dtype_lower = self._data_type.lower()

    @property
    def delivery_note(self) -> delivery_note.DeliveryNote:
        return self._delivery_note

    @property
    def sampling_info(self) -> sampling_info.SamplingInfo:
        return self._sampling_info

    @property
    def analyse_info(self) -> analyse_info.AnalyseInfo:
        return self._analyse_info

    @property
    def metadata(self) -> metadata.Metadata:
        return self._metadata

    @property
    def dataset_name(self) -> str:
        return self._dataset_name

    @property
    def reporting_institute(self) -> str:
        return self._delivery_note.reporting_institute_code

    @property
    def zip_archive_path(self) -> pathlib.Path:
        return self._zip_archive_path

    @property
    def unzipped_archive_directory(self) -> pathlib.Path:
        """Private to this holder's lifetime unless load_from_temp_folder is set."""
        return self._unzipped_archive_directory

    @property
    def shark_data_path(self) -> pathlib.Path:
        return self.unzipped_archive_directory / "shark_data.txt"

    @property
    def received_data_directory(self) -> pathlib.Path:
        return self.unzipped_archive_directory / "received_data"

    @property
    def processed_data_directory(self) -> pathlib.Path:
        return self.unzipped_archive_directory / "processed_data"

    @property
    def delivery_note_path(self) -> pathlib.Path:
        return self.processed_data_directory / "delivery_note.txt"

    @property
    def sampling_info_path(self) -> pathlib.Path:
        return self.processed_data_directory / "sampling_info.txt"

    @property
    def analyse_info_path(self) -> pathlib.Path:
        return self.processed_data_directory / "analyse_info.txt"

    @property
    def metadata_path(self) -> pathlib.Path:
        return self.processed_data_directory / "metadata.txt"

    @property
    def import_matrix_mapper(self) -> ImportMatrixMapper:
        return self._import_matrix_mapper

    @property
    def min_year(self) -> str:
        return str(min(self.data["datetime"]).year)

    @property
    def max_year(self) -> str:
        return str(max(self.data["datetime"]).year)

    @property
    def min_date(self) -> str:
        return min(self.data["datetime"]).strftime(self._date_str_format)

    @property
    def max_date(self) -> str:
        return max(self.data["datetime"]).strftime(self._date_str_format)

    @property
    def min_longitude(self) -> str:
        if "sample_longitude_dd" in self.data.columns:
            return str(min(self.data["sample_longitude_dd"].cast(float)))
        return str(min(self.data["sample_reported_longitude"].cast(float)))

    @property
    def max_longitude(self) -> str:
        if "sample_latitude_dd" in self.data.columns:
            return str(max(self.data["sample_latitude_dd"].cast(float)))
        return str(max(self.data["sample_reported_longitude"].cast(float)))

    @property
    def min_latitude(self) -> str:
        if "sample_latitude_dd" in self.data.columns:
            return str(min(self.data["sample_latitude_dd"].cast(float)))
        return str(min(self.data["sample_reported_latitude"].cast(float)))

    @property
    def max_latitude(self) -> str:
        if "sample_latitude_dd" in self.data.columns:
            return str(max(self.data["sample_latitude_dd"].cast(float)))
        return str(max(self.data["sample_reported_latitude"].cast(float)))

    def _unzip_archive(self):
        if self._load_from_temp_folder:
            temp_dir = utils.get_temp_directory("zip")
            cached = temp_dir / self._zip_archive_path.stem
            if cached.exists():
                self._unzipped_archive_directory = cached
                adm_logger.log_workflow(
                    f"Zip archive loaded directly from unpacked archive in temp folder"
                    f"...{cached}",
                    level=adm_logger.WARNING,
                )
                return
        else:
            # The holder still needs the extracted files after this method returns.
            workspace = tempfile.TemporaryDirectory(prefix="sharkadm-")
            weakref.finalize(self, workspace.cleanup)
            temp_dir = pathlib.Path(workspace.name)
        self._unzipped_archive_directory = utils.unzip_file(
            self._zip_archive_path, temp_dir
        )

    def _load_delivery_note(self) -> None:
        if not self.delivery_note_path.exists():
            adm_logger.log_workflow(
                f"Delivery note not found: {self.delivery_note_path}",
                level=adm_logger.DEBUG,
            )
            return
        self._delivery_note = delivery_note.DeliveryNote.from_txt_file(
            self.delivery_note_path, mapper=self._import_matrix_mapper
        )

    def _load_sampling_info(self) -> None:
        if not self.sampling_info_path.exists():
            adm_logger.log_workflow(
                f"No sampling info file for {self.dataset_name}", level=adm_logger.INFO
            )
            return
        self._sampling_info = sampling_info.SamplingInfo.from_txt_file(
            self.sampling_info_path
        )

    def _load_analyse_info(self) -> None:
        if not self.analyse_info_path.exists():
            adm_logger.log_workflow(
                f"No analyse info file for {self.dataset_name}", level=adm_logger.INFO
            )
            return
        self._analyse_info = analyse_info.AnalyseInfo.from_txt_file(
            self.analyse_info_path
        )

    def _load_metadata(self) -> None:
        if not self.metadata_path.exists():
            adm_logger.log_workflow(
                f"No metadata file for {self.dataset_name}", level=adm_logger.INFO
            )
            return
        self._metadata = metadata.Metadata.from_txt_file(
            self.metadata_path, mapper=self._import_matrix_mapper
        )

    def _check_data_source(self, data_source: PolarsDataFile) -> None:
        if data_source.data_type.lower() != self.data_type.lower():
            msg = f"Data source {data_source} is not of type {self.data_type}"
            adm_logger.log_workflow(msg, level=adm_logger.ERROR)
            raise ValueError(msg)

    @staticmethod
    def _get_data_from_data_source(data_source: PolarsDataFile) -> pd.DataFrame:
        data = data_source.get_data()
        # data = data.fillna("")
        # data.reset_index(inplace=True, drop=True)
        return data

    def _set_data_source(self, data_source: PolarsDataFile) -> None:
        """Sets a single data source to self._data"""
        self._add_data_source(data_source)
        self._data = self._get_data_from_data_source(data_source)

    def _add_data_source(self, data_source: PolarsDataFile) -> None:
        """Adds a data source to instance variable self._data_sources.
        This method is not adding to data itself."""
        # self._check_data_source(data_source)
        self._data_sources[str(data_source)] = data_source

    def _load_data(self) -> None:
        if not self.shark_data_path.exists():
            adm_logger.log_workflow(
                f"Could not find any data file in delivery: {self.shark_data_path}",
                level=adm_logger.ERROR,
            )
            return
        d_source = CsvRowFormatPolarsDataFile(
            path=self.shark_data_path, data_type=self.data_type, nodc_conf=self.config
        )
        self._set_data_source(d_source)

    def remove_processed_data_directory(self) -> None:
        self._remove_directory(self.processed_data_directory)

    def remove_received_data_directory(self) -> None:
        self._remove_directory(self.received_data_directory)

    def remove_files_in_processed_directory(self, file_names: list[str]) -> None:
        names = {name: True for name in file_names}
        for path in self.processed_data_directory.iterdir():
            if names.get(path.name):
                os.remove(path)

    def modify_files_in_processed_directory(
        self, file_names: list[str], func: Callable | None = None, **kwargs
    ) -> None:
        names = {name: True for name in file_names}
        for path in self.processed_data_directory.iterdir():
            if names.get(path.name):
                func(path, **kwargs)

    def remove_readme_files(self) -> None:
        for path in self.unzipped_archive_directory.iterdir():
            if "readme" in path.name.lower():
                os.remove(path)

    def list_files(self) -> list[pathlib.Path]:
        paths = []
        for root, dirs, files in os.walk(self.unzipped_archive_directory):
            for file in files:
                path = pathlib.Path(root, file).relative_to(
                    self.unzipped_archive_directory.parent
                )
                paths.append(path)
        return paths

    def _remove_directory(self, directory: pathlib.Path) -> None:
        if not directory.exists():
            return
        adm_logger.log_workflow(
            f"Removing directory: "
            f"{directory.relative_to(self.unzipped_archive_directory.parent)}",
            level=adm_logger.WARNING,
        )
        shutil.rmtree(directory)
