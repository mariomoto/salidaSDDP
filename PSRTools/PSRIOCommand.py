import pandas as pd
import os
import re
import reprlib
import psr.factory
from PSRTools.FactoryLock import PSR_FACTORY_LOCK
from PSRTools.Parameters import (
    DICT_PSRFILE_PSRIOOBJECT,
    HOUR_TO_BLOCK,
    parse_formats,
    VALID_LEVELS,
)
from utils import my_print

class PSRIOCommand:
    def __init__(
        self,
        study: psr.factory.Study,
        pathname: str,
        original_path: str,
        command: str,
        levels: str,
        spawn: str,
        file: str,
        agents: str,
    ):
        self.study = study
        self.pathname = pathname
        self.original_path = original_path
        self.command = command
        self.formats = parse_formats(command)
        self.levels = levels if levels else "X"
        self.spawn = spawn
        self.file = file
        if "tbl" in self.formats and not re.fullmatch(r"[A-Za-z0-9_]+", self.file):
            raise ValueError(f"Invalid source filename for tbl output: {self.file!r}")
        self.agents = agents
        self.local_agents = agents
        self.dict_psrio_objects = dict()
        # Filled by process_bin_to_dataframe for the README: reported code -> agent name,
        # the source file's units, and the divisor applied to its values.
        self.agent_names: dict[int, str] = {}
        self.units = ""
        self.factor: float = 1

        invalid_chars = set(self.levels) - VALID_LEVELS if any(
            fmt != "tbl" for fmt in self.formats
        ) else set()
        if invalid_chars:
            raise ValueError(
                f"Invalid level characters {invalid_chars} in levels='{self.levels}'. "
                f"Valid characters are: {sorted(VALID_LEVELS)}"
            )

    def __repr__(self):
        return f"PSRIOCommand(command={self.command}, levels={self.levels}, spawn={self.spawn}, file={self.file}, agents={self.agents})"

    def process_bin_to_dataframe(self) -> pd.DataFrame:

        dataframe_pathname = os.path.join(self.pathname, self.file + ".hdr")
        short_folder = os.path.join("...", os.path.basename(os.path.normpath(self.original_path)))
        short_pathname = os.path.join(short_folder, self.file + ".hdr")
        missing = [
            f"{self.file}.{ext}"
            for ext in ("hdr", "bin")
            if not os.path.isfile(os.path.join(self.pathname, f"{self.file}.{ext}"))
        ]
        if missing:
            raise FileNotFoundError(f"{', '.join(missing)} not found in '{short_folder}'.")

        # keys = {gerter, gerhid, gerbat, gergnd,}
        psrio_object_type = DICT_PSRFILE_PSRIOOBJECT[self.file].object_type
        # if self.file == gerter: palnt_object = "ThermalPlant", etc.
        operation_name = " and ".join(f"bin_to_{fmt}" for fmt in self.formats)
        my_print(f"{operation_name}: {psrio_object_type=}.")
        with PSR_FACTORY_LOCK:
            psrio_objects = self.study.get(psrio_object_type)
        assert isinstance(psrio_objects, list)
        with PSR_FACTORY_LOCK:
            if self.agents.strip() == "":
                # self.local_agents == '' means all agents are selected
                self.local_agents = ";".join(
                    [psrio_object.name for psrio_object in psrio_objects]
                )
            for psrio_object in psrio_objects:
                # This goes for every psrio_object within the study. It should be reduced down to the chosen psrio_object (agents).
                psrio_object_name = psrio_object.name.strip()
                if psrio_object_name in self.local_agents:
                    self.dict_psrio_objects.update({psrio_object_name: psrio_object.code})

        agents_list = self.local_agents.split(";")
        load_options = {"FilterAgents": agents_list}

        filter_failed = False
        try:
            with PSR_FACTORY_LOCK:
                df_f_agents = psr.factory.load_dataframe(
                    dataframe_pathname,
                    options=load_options,
                )
        except psr.factory.api.FactoryException as e:
            # The filter fails if any requested agent is absent from the file: reload unfiltered.
            error_msg = str(e).replace(dataframe_pathname, short_pathname)
            my_print(f"PSRIOCommand.{operation_name}: {error_msg} Retrying without agent filter.")
            filter_failed = True
            try:
                with PSR_FACTORY_LOCK:
                    df_f_agents = psr.factory.load_dataframe(dataframe_pathname)
            except psr.factory.api.FactoryException as e2:
                error_msg = str(e2).replace(dataframe_pathname, short_pathname)
                my_print(f"PSRIOCommand.{operation_name}: {error_msg}")
                print(self)
                raise RuntimeError(
                    f"Failed to load dataframe from '{short_pathname}': {error_msg}"
                ) from e2

        with PSR_FACTORY_LOCK:
            df_p_agents = df_f_agents.to_pandas()
            try:
                units = df_f_agents.get("Units")
            except psr.factory.api.FactoryException:
                units = ""
        self.units = units.strip() if isinstance(units, str) else ""

        if filter_failed:
            df_p_agents.columns = [str(name).strip() for name in df_p_agents.columns]
            requested = [agent.strip() for agent in agents_list if agent.strip()]
            present = [agent for agent in requested if agent in df_p_agents.columns]
            missing = [agent for agent in requested if agent not in df_p_agents.columns]
            if missing:
                my_print(
                    f"PSRIOCommand.bin_to_parquet: {len(missing)} agents not found in '{short_pathname}', ignored: {reprlib.repr(missing)}"
                )
            if not present:
                raise RuntimeError(
                    f"None of the requested agents found in '{short_pathname}'."
                )
            df_p_agents = df_p_agents[list(dict.fromkeys(present))]

        names = df_p_agents.columns.tolist()
        codes = [self.dict_psrio_objects[name] for name in names]
        self.agent_names = dict(zip(codes, names))
        df_p_agents.columns = codes

        has_hour = "hour" in df_p_agents.index.names
        df_p_agents = self.group_by(df_p_agents)

        self.factor = DICT_PSRFILE_PSRIOOBJECT[self.file].factor
        if self.file in {"tarimn", "dmcmgb"} and not has_hour:
            self.factor = 1000
        df_p_agents /= self.factor

        return df_p_agents

    @staticmethod
    def save_dataframe(df: pd.DataFrame, filepath: str, fmt: str) -> None:
        match fmt:
            case "parquet":
                df.to_parquet(filepath)
            case "csv":
                df.to_csv(filepath)
            case _:
                raise ValueError(f"Unsupported format: {fmt!r}")

    def group_by(self, df_p_agents: pd.DataFrame) -> pd.DataFrame:

        has_hour = "hour" in df_p_agents.index.names
        has_block = "block" in df_p_agents.index.names
        hourly_blocks = has_hour and "B" in self.levels

        if has_hour:
            days = (df_p_agents.index.get_level_values("hour") - 1) // 24 + 1
            hours = (df_p_agents.index.get_level_values("hour") - 1) % 24

            level_arrays = [
                df_p_agents.index.get_level_values("year"),
                df_p_agents.index.get_level_values("month"),
                days,
                hours,
            ]
            level_names = ["year", "month", "day", "hour"]
            if hourly_blocks:
                level_arrays[-1] = hours.map(HOUR_TO_BLOCK)
                level_names[-1] = "block"
        else:
            level_arrays = [
                df_p_agents.index.get_level_values(str(name))
                for name in df_p_agents.index.names
                if name not in ("scenario", "block")
            ]
            level_names = [
                str(name) for name in df_p_agents.index.names
                if name not in ("scenario", "block")
            ]

        if has_block:
            level_arrays.append(df_p_agents.index.get_level_values("block"))
            level_names.append("block")

        if "scenario" in df_p_agents.index.names:
            level_arrays.append(df_p_agents.index.get_level_values("scenario"))
            level_names.append("scenario")

        df_p_agents.index = pd.MultiIndex.from_arrays(level_arrays, names=level_names)

        groupby_levels = level_names.copy()
        for level in self.levels:
            match level:
                case "Y":
                    if "year" in groupby_levels:
                        groupby_levels.remove("year")
                case "M":
                    if "month" in groupby_levels:
                        groupby_levels.remove("month")
                case "D":
                    if "day" in groupby_levels:
                        groupby_levels.remove("day")
                case "H":
                    if "hour" in groupby_levels:
                        groupby_levels.remove("hour")
                case "B":
                    if not hourly_blocks and "block" in groupby_levels:
                        groupby_levels.remove("block")

        operation = DICT_PSRFILE_PSRIOOBJECT[self.file].operation
        match operation:
            case "mean":
                df_p_agents = df_p_agents.groupby(groupby_levels).mean()
            case "sum":
                df_p_agents = df_p_agents.groupby(groupby_levels).sum()
            case _:
                my_print(f"Operation '{operation}' not found, falling back to 'sum'.")
                df_p_agents = df_p_agents.groupby(groupby_levels).sum()

        if "scenario" in groupby_levels and "S" in self.levels:
            groupby_levels.remove("scenario")
            df_p_agents = df_p_agents.groupby(groupby_levels).mean()

        # Re-insert grouped-away levels as constant values
        for level in self.levels:
            match level:
                case "Y":
                    if "year" in level_names:
                        df_p_agents["year"] = 1
                        df_p_agents = df_p_agents.set_index("year", append=True)
                case "M":
                    if "month" in level_names:
                        df_p_agents["month"] = 1
                        df_p_agents = df_p_agents.set_index("month", append=True)
                case "D":
                    if "day" in level_names:
                        df_p_agents["day"] = 1
                        df_p_agents = df_p_agents.set_index("day", append=True)
                case "H":
                    if "hour" in level_names:
                        df_p_agents["hour"] = 1
                        df_p_agents = df_p_agents.set_index("hour", append=True)
                case "B":
                    if not hourly_blocks and "block" in level_names:
                        df_p_agents["block"] = 1
                        df_p_agents = df_p_agents.set_index("block", append=True)

        # Reorder index levels to match original level_names order
        final_levels: list[str] = [l for l in level_names if l in df_p_agents.index.names]
        df_p_agents = df_p_agents.reorder_levels(final_levels)

        return df_p_agents
