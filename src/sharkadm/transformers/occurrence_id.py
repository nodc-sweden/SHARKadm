import pathlib
import shutil

from sharkadm import event, utils
from sharkadm.sharkadm_logger import adm_logger

from ..data import PolarsDataHolder
from ..utils import svn
from .base import PolarsTransformer

nodc_occurrence_id = None
try:
    import nodc_occurrence_id
    from nodc_occurrence_id import event as occurrence_event
    from nodc_occurrence_id.occurrence import OccurrencesDatabase
except ModuleNotFoundError as e:
    module_name = str(e).split("'")[-2]
    adm_logger.log_workflow(
        f'Could not import package "{module_name}" in module {__name__}. '
        f"You need to install this dependency if you want to use this module.",
        level=adm_logger.WARNING,
    )


class AddOccurrenceId(PolarsTransformer):
    valid_data_types = (
        "zoobenthos",
        "plankton_imaging",
        "harbourseal",
        "greyseal",
    )

    def __init__(
        self,
        *args,
        add_if_valid: bool = False,
        force_new_occurrences: list[str] | None = None,
        create_backup_db: bool = False,
        inspect_diff_in_winmerge: bool = False,
        sort_db: bool = True,
        **kwargs,
    ):
        super().__init__(*args, *kwargs)
        self._add_if_valid = add_if_valid
        self._force_new_occurrences = force_new_occurrences
        self._create_backup_db = create_backup_db
        self._inspect_diff_in_winmerge = inspect_diff_in_winmerge
        self._sort_db = sort_db
        self.col_to_set = ""  # Is set in self._transform
        self.database: OccurrencesDatabase | None = None
        self.valid_matches = []
        self._backup_db_path: pathlib.Path | None = None
        self._svn_commit = kwargs.get("svn_commit", False)

        occurrence_event.subscribe(
            occurrence_event.Events.MISSING_MANDATORY_COLUMNS,
            self._on_missing_mandatory_columns,
        )

        occurrence_event.subscribe(occurrence_event.Events.PROGRESS, self._on_progress)
        occurrence_event.subscribe(
            occurrence_event.Events.NR_VALID_NOT_ADDED, self._on_valid_not_added
        )
        occurrence_event.subscribe(occurrence_event.Events.NR_NEW, self._on_other_result)
        occurrence_event.subscribe(
            occurrence_event.Events.NR_VALID_ADDED, self._on_valid_added
        )
        occurrence_event.subscribe(
            occurrence_event.Events.NR_PERFECT_MATCH, self._on_other_result
        )
        occurrence_event.subscribe(
            occurrence_event.Events.DATABASE_IS_UPDATED, self._on_db_updated
        )

    @staticmethod
    def get_transformer_description() -> str:
        return (
            "Assigns Occurrence IDs to records by matching them against existing "
            "occurrence databases. Reuses existing IDs for matching occurrences "
            "and generates new IDs for previously unidentified occurrences. "
            "Depending on the configuration, valid matches can also be assigned "
            "IDs, and new occurrences can be forced."
        )

    def _transform(self, data_holder: PolarsDataHolder) -> None:
        if not nodc_occurrence_id:
            self._log(
                "Missing package nodc_occurrence_id to add occurrence_id",
                level=adm_logger.ERROR,
            )
            return

        # 1: Kolla om perfekt match finns i databas
        #    Lägg till dessa id i data

        # 2: Om EJ nära perfekt match i databas.
        #    Skapa nytt id och lägg till i data och databas

        # 3: Om när match. Logga _temp_occurence_id som man sedan kan sätta nya ????

        self.database = nodc_occurrence_id.get_occurrence_database_for_data_type(
            data_holder.config, data_holder.data_type_internal, sort_db=self._sort_db
        )
        self.col_to_set = self.database.id_column
        self.valid_matches = []

        if self._create_backup_db:
            self._create_db_backup()

        data_holder.data = self.database.add_occurrence_id_to_data_and_database(
            data_holder.data,
            add_if_valid=self._add_if_valid,
            force_new_occurrences=self._force_new_occurrences,
        )

        if self._svn_commit:
            svn.commit_files(self.database.db_path)

        if self._inspect_diff_in_winmerge and self._backup_db_path:
            try:
                utils.open_files_in_winmerge(
                    str(self._backup_db_path), str(self.database.db_path)
                )
            except Exception as e:
                self._log(str(e), level=adm_logger.DEBUG)

    def _create_db_backup(self) -> None:
        self._backup_db_path = (
            utils.TEMP_DIRECTORY
            / f"{self.database.db_path.stem}_old{self.database.db_path.suffix}"
        )
        shutil.copy2(self.database.db_path, self._backup_db_path)

    def _on_missing_mandatory_columns(self, data: dict) -> None:
        self._svn_commit = False
        self._log(
            f"Could not add {self.col_to_set}: {data['msg']}",
            level=adm_logger.WARNING,
        )

    def _on_progress(self, data: dict) -> None:
        event.post_event("progress", data)

    def _on_valid_added(self, data: dict) -> None:
        level = adm_logger.WARNING
        self._log(f"Occurrence_id ADDED: {data.get('msg', '')}", level=level)

    def _on_valid_not_added(self, data: dict) -> None:
        level = adm_logger.WARNING
        self._log(f"Occurrence_id NOT ADDED: {data.get('msg', '')}", level=level)

    def _on_other_result(self, data: dict) -> None:
        level = adm_logger.WARNING
        self._log(data.get("msg", ""), level=level)

    def _on_db_updated(self, data: dict) -> None:
        msg = "There are indications that occurrence databases are updated..."
        if data.get("new_db"):
            msg = f"New occurrence databases created: {data.get('new_db')}"
        if data.get("updated_db"):
            msg = f"Occurrence databases updated: {data.get('updated_db')}"
        self._log(
            msg,
            level=adm_logger.WARNING,
        )
