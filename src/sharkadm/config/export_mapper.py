import polars as pl

from sharkadm import config
from sharkadm.config import Config


class ExportMapper:
    def __init__(self, nodc_conf: Config):
        self._nodc_conf = nodc_conf
        self._translate_headers = config.get_translate_headers_config(nodc_conf)
        self._load_config()

    def _load_config(self) -> None:
        path = self._nodc_conf.get_path("export_mapper")
        if not path or not path.exists():
            self._config = pl.DataFrame()
            return
        self._config = pl.read_csv(
            path,
            encoding="cp1252",
            separator="\t",
            # infer_schema=False,
            # missing_utf8_is_empty_string=True,
        )

    @property
    def columns(self) -> list[str]:
        return self._config.columns

    def get_mapper(self, to: str, map_from: str = "internal") -> dict[str, str]:
        mapper = {}
        if to in self._translate_headers.columns:
            mapper = self._translate_headers.get_mapper(to)
        mapper.update(dict(zip(self._config[map_from], self._config[to])))
        mapper.update(self._get_no_unit_mapper(mapper))
        mapper.update(self._get_no_copy_variable_or_unit_mapper(mapper))
        return mapper

    @staticmethod
    def _get_no_copy_variable_or_unit_mapper(mapper: dict[str, str]) -> dict[str, str]:
        return_mapper = {}
        for key, value in mapper.items():
            if key.startswith("COPY_VARIABLE."):
                return_mapper[key.split(".")[1].strip()] = value
        return return_mapper

    @staticmethod
    def _get_no_unit_mapper(mapper: dict[str, str]) -> dict[str, str]:
        return dict((key.split("(")[0].strip(), value) for key, value in mapper.items())
