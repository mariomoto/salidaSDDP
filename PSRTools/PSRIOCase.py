from __future__ import annotations

from collections import defaultdict
from typing import List
import inspect
import pandas as pd
import os
import re
import psr.factory
from PSRTools.FactoryLock import PSR_FACTORY_LOCK
from PSRTools.Parameters import DICT_PSRFILE_PSRIOOBJECT
from PSRTools.Parameters import LIST_PSRIOOBJECT
from PSRTools.Parameters import PSRIO_COMMANDS, parse_formats, parse_table_case_id
from PSRTools.PSRIOCommand import PSRIOCommand
from PSRTools.Readme import Report, write_readme
from PSRTools.SeedDeck import CLONE_COUNT, SDDP_DAT, get_initial_year, requested_files
from utils import my_print, convert_to_short_path, read_command_file


class PSRIOCase:

    def __init__(
        self,
        output_path: str,
        psr_study_path: str,
        original_path: str,
        psrio_commands_strings: List[str],
        study: psr.factory.Study | None = None,
        initial_year: int | None = None,
    ):
        """study/initial_year: seed study and the clone's own ANO INICIAL for folders without a full deck."""
        self.output_path = output_path
        self.pathname = psr_study_path
        self.original_path = original_path
        if study is None:
            with PSR_FACTORY_LOCK:
                study = psr.factory.load_study(psr_study_path)
        self.study: psr.factory.Study = study
        self.psrio_commands: defaultdict[str, List[PSRIOCommand]] = defaultdict(list)

        self.gen_bus_dict = defaultdict(str)
        gen_bus_filepath = os.path.join(self.output_path, "gen_bus.csv")

        with open(gen_bus_filepath, "w", encoding="utf-8") as f:
            f.write("genName,genCode,busName,busCode,tech\n")
            for psrio_object in LIST_PSRIOOBJECT:
                with PSR_FACTORY_LOCK:
                    plants = self.study.get(psrio_object)
                assert isinstance(plants, list)
                for plant in plants:
                    bus = self.get_bus(plant)
                    if isinstance(bus, psr.factory.api.DataObject):
                        with PSR_FACTORY_LOCK:
                            plant_name = plant.name.strip()
                            plant_code = plant.code
                            bus_name = bus.name.strip()
                            bus_code = bus.code
                        if plant_name[3] == ".":
                            tech = plant_name[0:3]
                        else:
                            tech = "HID"
                        f.write(
                            f"{plant_name},{plant_code},{bus_name},{bus_code},{tech}\n"
                        )
                        self.gen_bus_dict[plant_name] = bus_name
        busbar_filepath = os.path.join(self.output_path, "busbar.csv")
        with PSR_FACTORY_LOCK:
            busbars = self.study.get("Bus")
        assert isinstance(busbars, list)
        with open(busbar_filepath, "w", encoding="utf-8") as f:
            f.write("busName,busCode,latitude,longitude\n")
            for bus in busbars:
                with PSR_FACTORY_LOCK:
                    lat = bus.get('Latitude')
                    lon = bus.get('Longitude')
                    bus_name = bus.name.strip()
                    bus_code = bus.code
                if isinstance(lat, list):
                    lat = lat[0] if lat else ""
                if isinstance(lon, list):
                    lon = lon[0] if lon else ""
                f.write(f"{bus_name},{bus_code},{lat},{lon}\n")

        if initial_year is None:
            with PSR_FACTORY_LOCK:
                initial_year = self.study.get("InitialYear")
        if not isinstance(initial_year, int):
            raise TypeError("Study InitialYear must be an integer")
        self.initial_year = initial_year

        with PSR_FACTORY_LOCK:
            number_stages = self.study.get("NumberStages")
        if not isinstance(number_stages, int):
            raise TypeError("Study NumberStages must be an integer")
        self.number_stages = number_stages
        with PSR_FACTORY_LOCK:
            self.number_simulations = self.study.get('NumberSimulations')

        for string in psrio_commands_strings:
            command, levels, spawn, file, agents = string.split(",")
            if "tbl" in parse_formats(command):
                raise ValueError("tbl commands must be processed from psrio_commands.csv with a case_id.")
            if parse_formats(command):
                if spawn.strip():
                    spawn_list = [spw.strip() for spw in spawn.strip().split(";")]
                    for spw in spawn_list:
                        match spw:
                            case "C":
                                spawn_file = "cmgbus"
                            case "D":
                                spawn_file = "demxba"
                            case "T":
                                spawn_file = "tarimn"
                            case "M":
                                spawn_file = "dmcmgb"
                            case _:
                                continue
                        spawn_agents = self.get_bus_agents(agents)
                        self.add_psrio_command(
                            psr_study_path,
                            command,
                            levels,
                            "_s",
                            spawn_file,
                            spawn_agents,
                        )

                self.add_psrio_command(
                    psr_study_path, command, levels, "", file, agents
                )

    def add_psrio_command(
        self, psr_study_path, command, levels, spawn, file, agents
    ) -> None:
        psrio_command = PSRIOCommand(
            self.study, psr_study_path, self.original_path, command, levels, spawn, file, agents
        )
        info = DICT_PSRFILE_PSRIOOBJECT.get(psrio_command.file)
        if info is None:
            raise ValueError(f"Unknown source file for CSV/Parquet output: {psrio_command.file!r}")
        base_filename = info.object_filename + psrio_command.levels + psrio_command.spawn
        self.psrio_commands[base_filename].append(psrio_command)

    def get_bus(self, plant) -> psr.factory.DataObject | None:
        """Safely get RefBus from plant, trying generators first then direct."""
        # Try generators path
        try:
            with PSR_FACTORY_LOCK:
                generators = plant.get("RefGenerators")
            if isinstance(generators, list) and generators:
                generator = generators[0]
                with PSR_FACTORY_LOCK:
                    return generator.get("RefBus")
        except Exception:
            pass

        # Fallback to direct RefBus
        try:
            with PSR_FACTORY_LOCK:
                return plant.get("RefBus")
        except Exception as e:
            current_method = (
                inspect.currentframe().f_code.co_name  # pyright: ignore[reportOptionalMemberAccess]
            )
            current_class = self.__class__.__name__
            prefix = f"{current_class}.{current_method}"
            with PSR_FACTORY_LOCK:
                plant_name = plant.name.strip()
            my_print(f"""
{prefix}: Factory Exception caught: {e}
{prefix}: Pathname: {self.original_path}.
{prefix}: Plant: {plant_name}.
{prefix}: Continuing without this plant...
            """)
            return None  # type: ignore

    def get_bus_agents(self, agents_string) -> str:
        agents_list = agents_string.split(";")
        bus_agents_list = [
            self.gen_bus_dict[agent]
            for agent in agents_list
            if agent in self.gen_bus_dict
        ]
        bus_agents_list = list(set(bus_agents_list))
        return ";".join(bus_agents_list)

    def run_psrio_commands(
        self,
        year_frames: dict[str, list[pd.DataFrame]] | None = None,
        reports: dict[str, Report] | None = None,
    ):
        for base_filename, psrio_command_list in self.psrio_commands.items():
            frames: List[tuple[PSRIOCommand, pd.DataFrame]] = []
            for psrio_command in psrio_command_list:
                try:
                    frames.append((psrio_command, psrio_command.process_bin_to_dataframe()))
                except (RuntimeError, FileNotFoundError, OSError) as e:
                    my_print(
                        f"PSRIOCase.run_psrio_commands: Error processing '{psrio_command.file}': {e}"
                    )
                    continue

            formats = dict.fromkeys(
                fmt for psrio_command in psrio_command_list for fmt in psrio_command.formats
                if fmt != "tbl"
            )
            combined: dict[tuple[int, ...], pd.DataFrame] = {}
            for fmt in formats:
                filepath = os.path.join(self.output_path, f"{base_filename}.{fmt}")
                selected = tuple(i for i, (cmd, _) in enumerate(frames) if fmt in cmd.formats)
                if selected not in combined:
                    parts = [frames[i][1] for i in selected]
                    df = pd.concat(parts, axis=1) if parts else pd.DataFrame()
                    combined[selected] = df.loc[:, ~df.columns.duplicated()]
                df = combined[selected]
                if fmt == "csv":
                    # CSV headers reload as strings, unlike numeric agent codes in memory.
                    df = df.rename(columns=str)

                if year_frames is not None and selected and "Y" in frames[selected[0]][0].levels:
                    # Keep each folder's contribution so means weight all folders equally.
                    year_frames.setdefault(filepath, []).append(df)
                    df = pd.concat(year_frames[filepath], axis=0)
                    operation = DICT_PSRFILE_PSRIOOBJECT[frames[selected[0]][0].file].operation
                    df = df.groupby(level=list(range(df.index.nlevels))).agg(operation)
                elif os.path.exists(filepath):
                    if fmt == "parquet":
                        existing = pd.read_parquet(filepath)
                    else:
                        existing = pd.read_csv(filepath, index_col=list(range(df.index.nlevels)))
                    df = pd.concat([existing, df], axis=0)

                try:
                    PSRIOCommand.save_dataframe(df, filepath, fmt)
                except ValueError as e:
                    my_print(
                        f"PSRIOCase.run_psrio_commands: Exception caught while saving {filepath}: {e}"
                    )
                else:
                    if reports is not None and selected:
                        report = reports.setdefault(os.path.basename(filepath), Report())
                        report.commands += [frames[i][0] for i in selected]
                        report.index = [str(name) for name in df.index.names]
                        report.columns = [str(column) for column in df.columns]

    def is_output_up_to_date(
        self, filepath: str, psrio_command_list: List[PSRIOCommand]
    ) -> bool:
        """True if filepath exists and is newer than every source .hdr/.bin it depends on."""
        if not os.path.exists(filepath):
            return False
        output_mtime = os.path.getmtime(filepath)
        for psrio_command in psrio_command_list:
            for ext in ("hdr", "bin"):
                source_path = os.path.join(
                    psrio_command.pathname, psrio_command.file + "." + ext
                )
                if os.path.exists(source_path) and os.path.getmtime(source_path) > output_mtime:
                    return False
        return True



class PSRIOCasesList:
    def __init__(self, output_path: str, clone_count: int = CLONE_COUNT):

        self.output_path = output_path
        # How many earlier years load_seed_study searches for a clone folder's seed study.
        self.clone_count = clone_count
        # Short path -> loaded study, or the FactoryException raised while loading it.
        self.studies: dict[str, psr.factory.Study | psr.factory.api.FactoryException] = {}
        psrio_commands: defaultdict[str, list[str]] = defaultdict(list)
        original_paths: dict[str, str] = {}
        table_requests: dict[tuple[int, str], tuple[int, str, str]] = {}
        with read_command_file(os.path.join(output_path, "psrio_commands.csv")) as f:
            header = [item.strip().lower() for item in next(f).strip().split(",")]
            if header.count("case_id") > 1:
                raise ValueError("psrio_commands.csv has more than one case_id column.")
            case_id_column = header.index("case_id") if "case_id" in header else None
            while line := f.readline().strip():
                line = [item.strip() for item in line.split(",")]
                command, psr_study_path, levels, spawn, file, agents, *_ = line
                if not os.path.isabs(psr_study_path):
                    raise ValueError(
                        f"pathname must be an absolute path, got: {psr_study_path!r}"
                    )
                original_path = psr_study_path
                formats = parse_formats(command)
                if "tbl" in formats:
                    case_text = line[case_id_column] if case_id_column is not None and case_id_column < len(line) else ""
                    case_id = parse_table_case_id(case_text)
                    for name in requested_files(line):
                        if not re.fullmatch(r"[A-Za-z0-9_]+", name):
                            raise ValueError(f"Invalid source filename for tbl output: {name!r}")
                        key = (case_id, name.casefold())
                        previous = table_requests.get(key)
                        if previous and os.path.normcase(os.path.normpath(previous[2])) != os.path.normcase(os.path.normpath(original_path)):
                            raise ValueError(f"PSR Cloud case {case_id}, file {name} has conflicting study paths.")
                        table_requests.setdefault(key, (case_id, name, original_path))
                    local_formats = [fmt for fmt in formats if fmt != "tbl"]
                    if not local_formats:
                        continue
                    command = ";".join(local_formats)
                psr_study_path = convert_to_short_path(psr_study_path)
                psrio_commands_strings = ",".join(
                    [command, levels, spawn, file, agents]
                )
                psrio_commands[psr_study_path].append(psrio_commands_strings)
                original_paths[psr_study_path] = original_path

        self.table_requests = list(table_requests.values())
        self.psrio_cases_list: List[PSRIOCase] = []
        for psr_study_path, psrio_commands_strings in psrio_commands.items():
            original_path = original_paths[psr_study_path]
            if not any(
                parse_formats(string.split(",")[0])
                for string in psrio_commands_strings
            ):
                my_print(
                    f"PSRIOCasesList: Skipping '{os.path.basename(original_path)}': no row has a valid command ({PSRIO_COMMANDS})."
                )
                continue
            my_print(f"PSRIOCasesList: {original_path}.")
            try:
                study = self.load_study(psr_study_path)
            except psr.factory.api.FactoryException as e:
                error_msg = str(e).replace(psr_study_path, original_path)
                seed_study, initial_year = self.load_seed_study(original_path, error_msg)
                case = PSRIOCase(
                    output_path, psr_study_path, original_path, psrio_commands_strings,
                    seed_study, initial_year,
                )
            else:
                case = PSRIOCase(output_path, psr_study_path, original_path, psrio_commands_strings, study)
            self.psrio_cases_list.append(case)

        if self.psrio_cases_list:
            sddp_filepath = os.path.join(output_path, "study.csv")
            with open(sddp_filepath, "w", encoding="utf-8") as f:
                f.write(f"InitialYear, {min(c.initial_year for c in self.psrio_cases_list)}\n")
                f.write(f"NumberStages, {sum(c.number_stages for c in self.psrio_cases_list)}\n")
                f.write(f"NumberSimulations, {self.psrio_cases_list[0].number_simulations}\n")

    def load_study(self, psr_study_path: str) -> psr.factory.Study:
        if psr_study_path not in self.studies:
            try:
                with PSR_FACTORY_LOCK:
                    self.studies[psr_study_path] = psr.factory.load_study(psr_study_path)
            except psr.factory.api.FactoryException as e:
                self.studies[psr_study_path] = e
        result = self.studies[psr_study_path]
        if isinstance(result, psr.factory.api.FactoryException):
            raise result
        return result

    def load_seed_study(self, original_path: str, error_msg: str) -> tuple[psr.factory.Study, int]:
        """For a clone folder without a full deck: the nearest earlier-year sibling study that loads, and the clone's ANO INICIAL."""
        folder = original_path.rstrip("\\/")
        abort = f"PSRIOCasesList: cannot load '{original_path}' ({error_msg})"
        if not folder[-4:].isdigit():
            raise ValueError(f"{abort}; pathname does not end in a 4-digit year to find its seed folder.")
        try:
            with open(os.path.join(folder, SDDP_DAT), "rb") as f:
                initial_year = get_initial_year(f.read())
        except (OSError, ValueError) as e:
            raise ValueError(f"{abort}; cannot read ANO INICIAL: {e}") from e
        tried = []
        for year in range(initial_year - 1, initial_year - self.clone_count - 1, -1):
            seed_path = folder[:-4] + str(year)
            if not os.path.isdir(seed_path):
                continue
            tried.append(seed_path)
            try:
                study = self.load_study(convert_to_short_path(seed_path))
            except psr.factory.api.FactoryException:
                continue
            my_print(f"PSRIOCasesList: '{original_path}' uses the study in '{seed_path}', InitialYear {initial_year}.")
            return study, initial_year
        if not self.clone_count:
            raise ValueError(f"{abort}; n_years is 1, so no earlier-year seed folder is searched.")
        raise ValueError(
            f"{abort}; no seed folder for years {initial_year - self.clone_count}-{initial_year - 1} loads"
            + (f" (tried {', '.join(tried)})." if tried else " (none exist).")
        )

    def get_cases(self) -> List[PSRIOCase]:
        return self.psrio_cases_list

    def run_psrio_commands(self):
        year_frames: dict[str, list[pd.DataFrame]] = {}
        reports: dict[str, Report] = {}
        if self.table_requests:
            from PSRTools.DatabricksTable import DatabricksTableWriter
            DatabricksTableWriter().write(self.table_requests)
        for case in self.psrio_cases_list:
            for base_filename, commands in case.psrio_commands.items():
                formats = {fmt for command in commands for fmt in command.formats}
                for fmt in formats:
                    filepath = os.path.join(self.output_path, f"{base_filename}.{fmt}")
                    if os.path.exists(filepath):
                        os.remove(filepath)
        for case in self.psrio_cases_list:
            case.run_psrio_commands(year_frames, reports)
        if reports:
            readme_path = write_readme(self.output_path, reports)
            my_print(f"PSRIOCasesList: report description written to {readme_path}.")
