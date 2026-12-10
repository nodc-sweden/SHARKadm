import pathlib
from enum import StrEnum
from typing import Sequence

import numpy as np
import polars as pl

from sharkadm.sharkadm_logger import adm_logger
from sharkadm.sharkadm_operator import OperatorInfo

from ..data import PolarsDataHolder
from .base import PolarsFileExporter

POPUP_WIDTH = 400
POPUP_HEIGHT = 300


class MarkerColor(StrEnum):
    # NOT_ACCEPTED = "orange"
    NOT_ACCEPTED = "orange"
    # ACCEPTED = "green"
    ACCEPTED = "orange"
    MASTER = "blue"
    MASTER_MATCH = "darkblue"
    IN_SHAPE = "pink"
    ON_LAND = "red"
    MANUAL_STATION = "blue"


class AreaColor(StrEnum):
    BUFFER = "gray"
    MASTER_RADIUS = "blue"
    MASTER_RADIUS_MATCH = "darkblue"
    MANUAL_RADIUS = "#3186cc"


nodc_station = None
try:
    import nodc_station
    from nodc_station.station_file import MatchingStation
    # from nodc_station.main import App
except ModuleNotFoundError as e:
    module_name = str(e).split("'")[-2]
    adm_logger.log_workflow(
        f'Could not import package "{module_name}" in module {__name__}. You need to '
        f"install this dependency if you want to use this module.",
        level=adm_logger.WARNING,
    )

folium = None
try:
    import branca.colormap as cm
    import folium
    import geopandas as gpd
    import shapely
    from xyzservices import providers
except (ModuleNotFoundError, ImportError) as e:
    module_name = str(e).split("'")[-2]
    adm_logger.log_workflow(
        f'Could not import package "{module_name}" in module {__name__}. You need to '
        f"install this dependency if you want to use this module.",
        level=adm_logger.WARNING,
    )

nodc_geography = None
try:
    import nodc_geography
except ModuleNotFoundError as e:
    module_name = str(e).split("'")[-2]
    adm_logger.log_workflow(
        f'Could not import package "{module_name}" in module {__name__}. You need to '
        f"install this dependency if you want to use this module.",
        level=adm_logger.WARNING,
    )


def get_popup_html_table(title: str, data: dict) -> str:
    lines = [
        f"""
        <body style="font-family:Verdana;"></body>
        <h1 style="font-size:14px;
            font-weight:bold">{title}</h1>
        <table style="font-size:12px;
            border-collapse:collapse;
            white-space: pre-wrap;">
        """
    ]

    for key, value in data.items():
        if isinstance(value, list):
            value = "<br>".join(value)
        lines.append(f"""
        <tr style="vertical-align:top; border:solid; border-width: 1px 0;">
            <td style="font-weight:bold">{key}</td>
            <td style="padding-inline:20px 5px">{value}</td>
        </tr>
        """)

    lines.append("""
        </table>
        """)

    html = "\n".join(lines)
    return html


class PolarsHtmlScatterMap(PolarsFileExporter):
    shape_layers: tuple[str, ...] = ()

    def __init__(
        self,
        column_name: str,
        by_percentage: bool = False,
        export_directory: str | pathlib.Path | None = None,
        export_file_name: str | pathlib.Path | None = None,
        depth_column: str = "sample_depth_m",
        **kwargs,
    ):
        super().__init__(export_directory, export_file_name, **kwargs)
        self._column_name = column_name
        self._by_percentage = by_percentage
        self._depth_column = depth_column
        self._colormap = cm.linear.YlGn_05

    @staticmethod
    def get_exporter_description() -> str:
        return "Creates a html scatter map."

    def _export(self, data_holder: PolarsDataHolder) -> OperatorInfo:
        if not folium:
            msg = f"Could not export {self.__class__.__name__}. folium package not found!"
            self._log(
                msg,
                level=adm_logger.WARNING,
            )
            return OperatorInfo(success=False, msg=msg)

        # lat_mid, lon_mid = self._get_mid_position_for_data(data_holder.data)
        self.m = folium.Map(
            # location=(lat_mid, lon_mid),
            zoom_start=6,
            tiles="Cartodb Positron",
        )
        self.m.fit_bounds(
            (
                (
                    data_holder.data["sample_latitude_dd"]
                    .replace("", None)
                    .cast(float)
                    .min(),
                    data_holder.data["sample_longitude_dd"]
                    .replace("", None)
                    .cast(float)
                    .min(),
                ),
                (
                    data_holder.data["sample_latitude_dd"]
                    .replace("", None)
                    .cast(float)
                    .max(),
                    data_holder.data["sample_longitude_dd"]
                    .replace("", None)
                    .cast(float)
                    .max(),
                ),
            )
        )

        if self._by_percentage:
            self._plot_by_percentage(data_holder)
        else:
            self._plot_boolean_column(data_holder)
            self._plot_float_column(data_holder)

        folium.LayerControl().add_to(self.m)
        export_path = self._get_path(data_holder)
        self.m.save(export_path)
        return OperatorInfo()

    def _plot_by_percentage(self, data_holder: PolarsDataHolder) -> None:
        if not self._by_percentage:
            return
        lat_col = "sample_latitude_dd"
        lon_col = "sample_longitude_dd"

        lats = []
        lons = []
        vals = []
        labels = []

        for (dt,), df in data_holder.data.unique(
            ["datetime", self._depth_column]
        ).group_by("datetime"):
            lats.append(float(df[lat_col][0]))
            lons.append(float(df[lon_col][0]))
            nr_vals = len(df)
            nr_true_vals = len(df.filter(pl.col(self._column_name)))

            val = nr_true_vals / nr_vals
            val = val * 100
            vals.append(val)
            lab = f"{self._column_name}: {nr_true_vals} / {nr_vals}"
            labels.append(lab)
        colormap = cm.linear.RdYlGn_06
        # colormap = colormap.scale(min(vals), max(vals))
        colormap = colormap.scale(0, 100)

        self._colormap = cm.LinearColormap(
            colors=colormap.colors[::-1], vmin=colormap.vmin, vmax=colormap.vmax
        )

        self._colormap.caption = self._column_name  # legend title

        for lat, lon, val, lab in zip(lats, lons, vals, labels):
            folium.CircleMarker(
                location=[lat, lon],
                radius=7,
                color=self._colormap(val),
                fill=True,
                fill_color=self._colormap(val),
                fill_opacity=0.8,
                popup=lab,
            ).add_to(self.m)

        self._colormap.add_to(self.m)

    def _plot_boolean_column(self, data_holder: PolarsDataHolder) -> None:
        if data_holder.data[self._column_name].dtype != pl.Boolean:
            return
        lat_col = "sample_latitude_dd"
        lon_col = "sample_longitude_dd"
        df = data_holder.data.unique([lat_col, lon_col])
        lats = list(df[lat_col].replace("", None).cast(float))
        lons = list(df[lon_col].replace("", None).cast(float))
        vals = [int(val) for val in df[self._column_name]]

        # self._colormap.scale(min(vals), max(vals))
        self._colormap = cm.StepColormap(["red", "green"], vmin=0, vmax=1)
        self._colormap.caption = self._column_name  # legend title

        for lat, lon, val in zip(lats, lons, vals):
            folium.CircleMarker(
                location=[lat, lon],
                radius=7,
                color=self._colormap(val),
                fill=True,
                fill_color=self._colormap(val),
                fill_opacity=0.8,
                popup=f"Value: {val}",
            ).add_to(self.m)

        self._colormap.add_to(self.m)

    def _plot_float_column(self, data_holder: PolarsDataHolder) -> None:
        if data_holder.data[self._column_name].dtype == pl.Boolean:
            return
        lat_col = "sample_latitude_dd"
        lon_col = "sample_longitude_dd"
        df = data_holder.data.unique([lat_col, lon_col])
        val_col = "val_col"
        df = df.with_columns(
            pl.when(pl.col(self._column_name).str.len_chars() == 0)
            .then(None)
            .otherwise(pl.col(self._column_name))
            .cast(float)
            .alias(val_col)
        )
        lats = list(df[lat_col])
        lons = list(df[lon_col])
        vals = list(df[val_col])
        self._colormap = self._colormap.scale(min(vals), max(vals))
        self._colormap.caption = self._column_name  # legend title

        for lat, lon, val in zip(lats, lons, vals):
            folium.CircleMarker(
                location=[lat, lon],
                radius=7,
                color=self._colormap(val),
                fill=True,
                fill_color=self._colormap(val),
                fill_opacity=0.8,
                popup=f"Value: {val}",
            ).add_to(self.m)

        self._colormap.add_to(self.m)

    def _get_path(self, data_holder: PolarsDataHolder) -> pathlib.Path:
        if not self._export_file_name:
            name = data_holder.dataset_name
            if " " in name:
                name = f"{name.split()[0]}___"
            self._export_file_name = f"scatter_map_{name}.html"
        path = pathlib.Path(self._export_directory, self._export_file_name)
        if path.suffix != ".html":
            path = pathlib.Path(str(path) + ".html")
        self._export_file_name = path.name
        return path


class PolarsHtmlMap(PolarsFileExporter):
    shape_layers: tuple[str, ...] = ()

    def __init__(
        self,
        export_directory: str | pathlib.Path | None = None,
        export_file_name: str | pathlib.Path | None = None,
        shape_layers: list[str] | None = None,
        shape_files: list[str | pathlib.Path] | None = None,
        highlight_stations_in_areas: bool = False,
        columns_to_show: list[str] | None = None,
        show_master_stations_within_radius: int | bool = False,
        show_accepted: bool = False,
        show_stations: list[str] | None = None,
        show_custom_positions: dict[str, list[dict]] | Sequence[dict] | None = None,
        show_lines_between_stations: bool = False,
        show_position_popup: bool = False,
        **kwargs,
    ):
        self._shape_layers = self.shape_layers or shape_layers or []
        self._shape_files = shape_files or []
        self._highlight_stations_in_areas = highlight_stations_in_areas
        self._epsg = kwargs.get("epsg", "3006")
        self._station_info = []
        self._matching_stations_by_reg_id = {}
        self._master_station_info = []
        self._other_stations_info = []
        self._gdfs = []
        self._points_in_areas = []
        self._columns_to_show = columns_to_show or []
        self._show_master_stations_within_radius = show_master_stations_within_radius
        self._show_accepted = show_accepted
        self._show_stations = show_stations
        self._show_custom_positions = show_custom_positions
        self._show_lines_between_stations = show_lines_between_stations
        self._show_position_popup = show_position_popup
        super().__init__(export_directory, export_file_name, **kwargs)

        self._master = None

    def _get_path(self, data_holder: PolarsDataHolder) -> pathlib.Path:
        if not self._export_file_name:
            name = data_holder.dataset_name
            if " " in name:
                name = f"{name.split()[0]}___"
            self._export_file_name = f"station_map_{name}.html"
        path = pathlib.Path(self._export_directory, self._export_file_name)
        if path.suffix != ".html":
            path = pathlib.Path(str(path) + ".html")
        self._export_file_name = path.name
        return path

    @staticmethod
    def get_exporter_description() -> str:
        return "Creates a html map with markers. Option to add shape-files"

    def _export(self, data_holder: PolarsDataHolder) -> OperatorInfo | None:
        if not folium:
            msg = f"Could not export {self.__class__.__name__}. folium package not found!"
            self._log(
                msg,
                level=adm_logger.WARNING,
            )
            return OperatorInfo(operator=self, success=False, msg=msg)

        if self._show_master_stations_within_radius or self._show_accepted:
            self._master = nodc_station.get_station_object(data_holder.config)

        # lat_mid, lon_mid = self._get_mid_position_for_data(data_holder.data)
        m = folium.Map(
            # location=(lat_mid, lon_mid),
            zoom_start=6,
            # tiles=None,
            # tiles="Cartodb Positron",
        )
        folium.TileLayer(providers.Esri.WorldStreetMap).add_to(m)
        m.fit_bounds(
            (
                (
                    data_holder.data["sample_latitude_dd"]
                    .replace("", None)
                    .cast(float)
                    .min(),
                    data_holder.data["sample_longitude_dd"]
                    .replace("", None)
                    .cast(float)
                    .min(),
                ),
                (
                    data_holder.data["sample_latitude_dd"]
                    .replace("", None)
                    .cast(float)
                    .max(),
                    data_holder.data["sample_longitude_dd"]
                    .replace("", None)
                    .cast(float)
                    .max(),
                ),
            )
        )

        # folium.TileLayer("OpenStreetMap").add_to(m)
        # folium.TileLayer(show=False).add_to(m)
        self._add_lat_lon_popup(m)
        self._add_shape_layers(m)
        self._add_shape_files(m)
        self._save_station_info(data_holder)
        self._save_master_station_info(data_holder)
        self._save_other_stations_info()

        self._check_points_in_areas()
        if self._show_master_stations_within_radius:
            self._add_master_markers(m)
            self._add_marker_master_radius(m)
            self._add_marker_buffer(m)
        self._add_other_station_markers(m)
        self._add_other_marker_radius(m)
        self._add_markers(m)
        self._add_lines_between_markers(m)
        self._add_custom_positions(m)
        folium.LayerControl().add_to(m)

        export_path = self._get_path(data_holder)
        m.save(export_path)

    @staticmethod
    def _get_mid_position_for_data(data: pl.DataFrame) -> (float, float):
        lat_mid = np.mean(
            [
                data["sample_latitude_dd"].replace("", None).cast(float).max(),
                data["sample_latitude_dd"].replace("", None).cast(float).min(),
            ]
        )
        lon_mid = np.mean(
            [
                data["sample_longitude_dd"].replace("", None).cast(float).max(),
                data["sample_longitude_dd"].replace("", None).cast(float).min(),
            ]
        )
        return lat_mid, lon_mid

    def _add_lat_lon_popup(self, m: "folium.Map"):
        if not self._show_position_popup:
            return
        m.add_child(folium.LatLngPopup())

    def _add_shape_layers(self, m: "folium.Map") -> None:
        if not self._shape_layers:
            return
        if not nodc_geography:
            self._log(
                f"Could not add shape layers to {self.__class__.__name__}. "
                f"Package nodc_qeography not found!",
                level=adm_logger.WARNING,
            )
            return
        for layer in self._shape_layers:
            shape = nodc_geography._get_shapefile_for_variable(layer)
            if not shape:
                self._log(
                    f"No shape file found for layer {layer}", level=adm_logger.WARNING
                )
                continue
            fg = folium.FeatureGroup(name=layer, show=True)
            folium.GeoJson(data=shape.gdf).add_to(fg)
            fg.add_to(m)
            self._gdfs.append(shape.gdf)

    def _add_shape_files(self, m: "folium.Map") -> None:
        if not self._shape_files:
            return
        for item in self._shape_files:
            path = pathlib.Path(item)
            gdf = gpd.read_file(path)
            gdf.crs = self._epsg
            fg = folium.FeatureGroup(name=path.stem, show=True)
            folium.GeoJson(data=gdf).add_to(fg)
            fg.add_to(m)
            self._gdfs.append(gdf)

    def _save_station_info(self, data_holder: PolarsDataHolder):
        cols_to_show = [col for col in self._columns_to_show if col in data_holder.data]
        red_df = data_holder.data.unique(
            [
                "sample_latitude_dd",
                "sample_longitude_dd",
            ]
        )
        if "datetime" in red_df.columns:
            red_df = red_df.sort("datetime")
        for info in red_df.to_dicts():
            accepted = False
            matching = None
            popup_data = {}
            if self._show_accepted:
                all_matching = self._master.get_matching_stations(
                    info.get("reported_station_name", info.get("station_name", "")),
                    info["sample_latitude_dd"],
                    info["sample_longitude_dd"],
                )
                matching: MatchingStation | None = all_matching.get_accepted_station()
                if matching:
                    accepted = True
                    popup_data = {
                        "Matchat stationsnamn": matching.station,
                        "Provplats ID": matching.reg_id,
                        "Synonymer": matching.synonyms,
                        "Avstånd till matchad station": f"{matching.distance} m",
                    }
                    self._matching_stations_by_reg_id[matching.reg_id] = matching

            y = info.get("sample_sweref99tm_y")
            x = info.get("sample_sweref99tm_x")
            if y:
                y = str(round(float(y)))
            else:
                y = "<Not translated>"

            if x:
                x = str(round(float(x)))
            else:
                x = "<Not translated>"

            popup_data.update(
                {
                    "Latitude DD": info["sample_latitude_dd"],
                    "Longitude DD": info["sample_longitude_dd"],
                    "Latitude DM": info.get("sample_latitude_dm", "<Not translated>"),
                    "Longitude DM": info.get("sample_longitude_dm", "<Not translated>"),
                    "sweref99tm_y": y,
                    "sweref99tm_x": x,
                }
            )

            for col in cols_to_show:
                popup_data[col] = info[col]

            html = get_popup_html_table(
                title=info.get("reported_station_name", info.get("station_name", "")),
                data=popup_data,
            )

            if not info["sample_latitude_dd"]:
                continue

            data = dict(
                lat_dd=float(info["sample_latitude_dd"]),
                lon_dd=float(info["sample_longitude_dd"]),
                sweref99tm_x=x,
                sweref99tm_y=y,
                station_name=info.get(
                    "reported_station_name", info.get("station_name", "")
                ),
                popup_html=html,
                in_areas=False,
                accepted=accepted,
                matching_station=matching,
                datetime=info.get("datetime"),
            )

            self._station_info.append(data)

    def _save_master_station_info(self, data_holder: PolarsDataHolder):
        if not self._show_master_stations_within_radius:
            return

        if self._show_master_stations_within_radius is True:
            all_df = self._master.gdf.copy()
        else:
            all_df = self._master.get_stations_within_buffer(
                data_holder.data, self._show_master_stations_within_radius
            )

        station_infos = all_df.to_dict(orient="records")

        for info in station_infos:
            html = get_popup_html_table(
                title=info["station_name"],
                data={
                    "Provplats ID": info["reg_id"],
                    "Synonymer": info["synonyms"],
                    "Radie": info["radius"],
                    "Latitude DD": info["lat_dd"],
                    "Longitude DD": info["lon_dd"],
                    "Latitude DM": info["lat_dm"],
                    "Longitude DM:": info["lon_dm"],
                    "sweref99tm_y": info["sweref99tm_y"],
                    "sweref99tm_x": info["sweref99tm_x"],
                },
            )
            info["popup_html"] = html
            self._master_station_info.append(info)

    def _save_other_stations_info(self):
        if not self._show_stations:
            return
        df = self._master.get_stations_by_name(self._show_stations)
        # station_infos = df.to_dict(orient="records")
        # for info in station_infos:
        for info in df.to_dicts():
            html = get_popup_html_table(
                title=info["station_name"],
                data={
                    "Provplats ID": info["reg_id"],
                    "Synonymer": info["synonyms"],
                    "Radie": info["radius"],
                    "Latitude DD": info["lat_dd"],
                    "Longitude DD": info["lon_dd"],
                    "Latitude DM": info["lat_dm"],
                    "Longitude DM:": info["lon_dm"],
                    "sweref99tm_y": info["sweref99tm_y"],
                    "sweref99tm_x": info["sweref99tm_x"],
                },
            )
            info["popup_html"] = html
            self._other_stations_info.append(info)

    def _check_points_in_areas(self):
        if not self._highlight_stations_in_areas:
            return
        if not self._gdfs:
            return
        for info in self._station_info:
            if not info.get("x"):
                self._log(
                    "Could not highlight stations in areas. "
                    "Missing column sample_sweref99tm_x",
                    level=adm_logger.ERROR,
                )
                raise KeyError("sample_sweref99tm_x and sample_sweref99tm_y")
            for gdf in self._gdfs:
                if sum(gdf.contains(shapely.Point(info["x"], info["y"]))):
                    info["in_areas"] = True
                    break

    def _add_markers(self, m: "folium.Map") -> None:
        fg = folium.FeatureGroup(name="Stations", show=True)
        for info in self._station_info:
            color = MarkerColor.NOT_ACCEPTED
            if info.get("location_on_land"):
                color = MarkerColor.ON_LAND
            elif info.get("accepted"):
                color = MarkerColor.ACCEPTED
            elif info.get("in_areas"):
                color = MarkerColor.IN_SHAPE
            iframe = folium.IFrame(
                info["popup_html"],
                # width=POPUP_WIDTH,
                height=POPUP_HEIGHT,
            )
            popup = folium.Popup(
                iframe,
                lazy=True,
                min_width=POPUP_WIDTH,
                max_width=POPUP_WIDTH,
                min_height=POPUP_HEIGHT,
                # max_height=POPUP_HEIGHT,
            )
            folium.Marker(
                location=[info["lat_dd"], info["lon_dd"]],
                tooltip=info["station_name"],
                popup=popup,
                icon=folium.Icon(color=color),
            ).add_to(fg)
        fg.add_to(m)

    def _add_lines_between_markers(self, m: "folium.Map") -> None:
        if not self._show_lines_between_stations:
            return
        fg = folium.FeatureGroup(name="Lines between stations", show=True)
        coordinates = []
        for info in self._station_info:
            print(f"{info=}")
            coordinates.append([info["lat_dd"], info["lon_dd"]])
        folium.PolyLine(
            locations=coordinates,
            color="#FF0000",
            weight=5,
            tooltip="From Boston to San Francisco",
        ).add_to(fg)
        fg.add_to(m)

    def _add_custom_positions(self, m: "folium.Map") -> None:
        if not self._show_custom_positions:
            return
        if not isinstance(self._show_custom_positions, dict):
            self._show_custom_positions = {
                "Custom positions": self._show_custom_positions
            }
        for name, data in self._show_custom_positions.items():
            fg = folium.FeatureGroup(name=name, show=True)
            rad_fg = folium.FeatureGroup(name=f"{name} radius", show=True)
            rad_info_present = False
            color = "black"
            for info in data:
                folium.Marker(
                    location=[info["lat_dd"], info["lon_dd"]],
                    popup=info.get("popup", None),
                    tooltip=info.get("tooltip", None),
                    icon=folium.Icon(
                        color=info.get("color", color), icon="glyphicon-remove-sign"
                    ),
                ).add_to(fg)
                if info.get("radius"):
                    rad_info_present = True
                    folium.Circle(
                        location=[info["lat_dd"], info["lon_dd"]],
                        radius=info.get("radius"),
                        color=info.get("color", color),
                        weight=1,
                        fill_opacity=0.6,
                        opacity=1,
                        fill_color=info.get("color", color),
                        fill=False,  # gets overridden by fill_color
                        # popup=info.get("popup", None),
                        # tooltip=info.get("tooltip", None),
                    ).add_to(rad_fg)

            fg.add_to(m)
            if rad_info_present:
                rad_fg.add_to(m)
        # radius = 50
        # folium.Circle(
        #     location=[info["lat_dd"], info["lon_dd"]],
        #     radius=radius,
        #     color="black",
        #     weight=1,
        #     fill_opacity=0.6,
        #     opacity=1,
        #     fill_color="black",
        #     fill=False,  # gets overridden by fill_color
        #     popup=info.get("popup", None),
        #     tooltip=info.get("tooltip", None),
        # ).add_to(m)

    def _add_marker_buffer(self, m: "folium.Map"):
        if not self._show_master_stations_within_radius:
            return
        fg = folium.FeatureGroup(name="Station buffer", show=False)
        for info in self._station_info:
            print(sorted(info))
            folium.Circle(
                location=[info["lat_dd"], info["lon_dd"]],
                tooltip=f"Radius: {self._show_master_stations_within_radius:_} m".replace(
                    "_", " "
                ),
                radius=self._show_master_stations_within_radius,
                fill_color=AreaColor.BUFFER,
                weight=0.5,
            ).add_to(fg)
        fg.add_to(m)

    def _add_master_markers(self, m: "folium.Map") -> None:
        if not self._master_station_info:
            return
        fg = folium.FeatureGroup(name="Master stations", show=True)
        for info in self._master_station_info:
            color = MarkerColor.MASTER
            if self._matching_stations_by_reg_id.get(info["reg_id"]):
                color = MarkerColor.MASTER_MATCH
            iframe = folium.IFrame(
                info["popup_html"], width=POPUP_WIDTH, height=POPUP_HEIGHT
            )
            popup = folium.Popup(
                iframe,
                lazy=True,
                min_width=POPUP_WIDTH,
                max_width=POPUP_WIDTH,
            )
            folium.Marker(
                location=[info["lat_dd"], info["lon_dd"]],
                tooltip=info["station_name"],
                popup=popup,
                # popup=info["text"],
                icon=folium.Icon(color=color),
            ).add_to(fg)
        fg.add_to(m)

    def _add_other_station_markers(self, m: "folium.Map") -> None:
        if not self._other_stations_info:
            return
        fg = folium.FeatureGroup(name="Other stations", show=True)
        for info in self._other_stations_info:
            color = MarkerColor.MANUAL_STATION
            iframe = folium.IFrame(
                info["popup_html"], width=POPUP_WIDTH, height=POPUP_HEIGHT
            )
            popup = folium.Popup(
                iframe,
                lazy=True,
                min_width=POPUP_WIDTH,
                max_width=POPUP_WIDTH,
            )
            folium.Marker(
                location=[info["lat_dd"], info["lon_dd"]],
                tooltip=info["station_name"],
                popup=popup,
                icon=folium.Icon(color=color),
            ).add_to(fg)
        fg.add_to(m)

    def _add_marker_master_radius(self, m: "folium.Map"):
        fg = folium.FeatureGroup(name="Master station radius", show=True)
        for info in self._master_station_info:
            color = AreaColor.MASTER_RADIUS
            if self._matching_stations_by_reg_id.get(info["reg_id"]):
                color = AreaColor.MASTER_RADIUS_MATCH
            folium.Circle(
                location=[info["lat_dd"], info["lon_dd"]],
                tooltip=f"Radius: {info['radius']:_} m".replace("_", " "),
                radius=int(info["radius"]),
                fill_color=color,
                weight=0.5,
            ).add_to(fg)
        fg.add_to(m)

    def _add_other_marker_radius(self, m: "folium.Map"):
        if not self._other_stations_info:
            return
        fg = folium.FeatureGroup(name="Other station radius", show=True)
        for info in self._other_stations_info:
            folium.Circle(
                location=[info["lat_dd"], info["lon_dd"]],
                tooltip=f"Radius: {info['radius']:_} m".replace("_", " "),
                radius=int(info["radius"]),
                fill_color=AreaColor.MANUAL_RADIUS,
                weight=0.5,
            ).add_to(fg)
        fg.add_to(m)
