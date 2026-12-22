from nodc_config import Config

from sharkadm.config import get_import_matrix_config, get_import_matrix_config_paths
from sharkadm.config.import_matrix import ImportMatrixConfig, ImportMatrixMapper

DTYPE_MAPPER = {
    "planktonbarcoding": "plankton_barcoding",
    "planktonimaging": "plankton_imaging",
    "epibenthosdropvideo": "epibenthos_dropvideo",
    "physicalandchemical": "physicalchemical",
    "PHYCHE".lower(): "physicalchemical",
    "marinebiotoxins": "marine_biotoxins",
    "Harbour seal": "harbourseal",
    "Grey seal": "greyseal",
}


def _get_mapped_datatype(data_type_synonym: str) -> str:
    dtype = data_type_synonym.lower().replace("_", "").replace(" ", "")
    return DTYPE_MAPPER.get(dtype, dtype)


class DataType:
    def __init__(self, nodc_conf: Config, data_type_internal: str | None = None):
        self._nodc_conf: Config = nodc_conf
        self._data_type_internal = data_type_internal
        self._import_matrix_config: ImportMatrixConfig | None = None

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}: {self._data_type_internal}"

    @property
    def data_type(self) -> str:
        return self._data_type_internal.capitalize()

    @property
    def data_type_internal(self) -> str:
        return self._data_type_internal

    @property
    def data_type_in_data(self) -> str:
        return self._data_type_internal.capitalize()

    @property
    def import_matrix(self) -> ImportMatrixConfig:
        if not self._import_matrix_config:
            self._import_matrix_config = get_import_matrix_config(
                self._nodc_conf, self._data_type_internal
            )
        return self._import_matrix_config

    def get_mapper(self, matrix_key: str) -> ImportMatrixMapper | None:
        if not matrix_key:
            return
        if not self.import_matrix:
            return
        return self.import_matrix.get_mapper(matrix_key)


class DataTypeUnknown(DataType):
    @property
    def data_type(self) -> str:
        return "unknown"

    @property
    def data_type_internal(self) -> str:
        return "unknown"

    @property
    def data_type_in_data(self) -> str:
        return "unknown"

    @property
    def import_matrix(self) -> None:
        return None


class DataTypePhysicalChemical(DataType):
    @property
    def data_type(self) -> str:
        return "PhysicalChemical"

    @property
    def data_type_internal(self) -> str:
        return self._data_type_internal

    @property
    def data_type_in_data(self) -> str:
        return "Physical and Chemical"


class DataTypeGreySeal(DataType):
    @property
    def data_type(self) -> str:
        return "GreySeal"

    @property
    def data_type_internal(self) -> str:
        return self._data_type_internal

    @property
    def data_type_in_data(self) -> str:
        return "Grey seal"


class DataTypeRingedSeal(DataType):
    @property
    def data_type(self) -> str:
        return "RingedSeal"

    @property
    def data_type_internal(self) -> str:
        return self._data_type_internal

    @property
    def data_type_in_data(self) -> str:
        return "Ringed seal"


class DataTypeHarbourSeal(DataType):
    @property
    def data_type(self) -> str:
        return "HarbourSeal"

    @property
    def data_type_internal(self) -> str:
        return self._data_type_internal

    @property
    def data_type_in_data(self) -> str:
        return "Harbour seal"


class DataTypeMarineBiotoxins(DataType):
    @property
    def data_type(self) -> str:
        return "MarineBiotoxins"

    @property
    def data_type_internal(self) -> str:
        return self._data_type_internal

    @property
    def data_type_in_data(self) -> str:
        return "Marine Biotoxins"


class DataTypeChlorophyll(DataType):
    @property
    def data_type(self) -> str:
        return "Chlorophyll"

    @property
    def data_type_internal(self) -> str:
        return self._data_type_internal

    @property
    def data_type_in_data(self) -> str:
        return "Chlorophyll"


class DataTypePlanktonImaging(DataType):
    @property
    def data_type(self) -> str:
        return "PlanktonImaging"

    @property
    def data_type_internal(self) -> str:
        return self._data_type_internal

    @property
    def data_type_in_data(self) -> str:
        return "Plankton Imaging"


class DataTypeHandler:
    def __init__(self, nodc_conf: Config):
        self._nodc_conf: Config = nodc_conf
        self._data_types: dict[str, DataType] = {}

    def get_data_type_obj(self, data_type_synonym: str) -> DataType:
        obj = self._data_types.get(data_type_synonym)
        if obj:
            return obj
        obj = _get_data_type(self._nodc_conf, data_type_synonym)
        if obj:
            self._data_types[data_type_synonym] = obj
        return obj


CLASS_MAPPER = {
    "unknown": DataTypeUnknown,
    "physicalchemical": DataTypePhysicalChemical,
    "marine_biotoxins": DataTypeMarineBiotoxins,
    "harbourseal": DataTypeHarbourSeal,
    "greyseal": DataTypeGreySeal,
    "ringedseal": DataTypeRingedSeal,
    "plankton_imaging": DataTypePlanktonImaging,
}


def _get_data_type(nodc_conf: Config, data_type_synonym: str) -> DataType | None:
    dtype_str = _get_mapped_datatype(data_type_synonym)
    if dtype_str == "unknown":
        return CLASS_MAPPER.get(dtype_str)(dtype_str)
    if not get_import_matrix_config_paths(nodc_conf).get(dtype_str):
        return
    cls = CLASS_MAPPER.get(dtype_str, DataType)
    return cls(nodc_conf, dtype_str)


def get_data_type_handler(nodc_conf: Config) -> DataTypeHandler:
    return DataTypeHandler(nodc_conf)
