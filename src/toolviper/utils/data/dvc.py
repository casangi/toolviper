import inspect
import os
import pathlib
import shutil
import zipfile
from collections import defaultdict

import dvc.api
import pandas as pd
import yaml

import toolviper.utils.console as console
import toolviper.utils.logger as logger
from toolviper.utils import parameter
from toolviper.utils.parameter import is_notebook
from toolviper.utils.tools import ChecksumError, calculate_checksum

colorize = console.Colorize()

# Constants
DVC_ENV_VAR = "DVC_METADATA_DIR"
DVC_RELATIVE_PATH = "data"


def _get_dvc_root_path() -> pathlib.Path:
    """Get the absolute path to the local metadata file."""
    dvc_path = os.getenv(DVC_ENV_VAR, DVC_RELATIVE_PATH)

    return pathlib.Path(dvc_path)


def version() -> None:
    """
    Print the version of data as given by DVC.
    Not yet implemented
    """
    return None


@parameter.validate()
def download(
    file: str | list[str],
    folder: str = ".",
    overwrite: bool = False,
    decompress: bool = True,
) -> None:
    """
    Download tool for data stored with dvc.

    Parameters
    ----------
    file : str or list of str
        Filename(s) as stored on an external source.
    folder : str, optional
        Destination folder. Defaults to ".".
    overwrite : bool, optional
        Whether to overwrite existing files. Defaults to False.
    decompress : bool, optional
        Whether to unzip downloaded files. Defaults to True.
    """
    logger.info("Initializing download...")

    toolviper_files = ToolviperDVCFiles()

    if isinstance(file, str):
        file = [file]

    dest_path = pathlib.Path(folder).resolve()
    if not dest_path.exists():
        logger.info(f"Creating path: {colorize.blue(str(dest_path))}")
        dest_path.mkdir(parents=True, exist_ok=True)

    available_files = get_files()
    missing_files = []
    for f_name in file:
        full_file_path = dest_path.joinpath(f_name)

        if full_file_path.exists() and not overwrite:
            logger.info(f"File already exists: {full_file_path}")
            continue

        if f_name not in available_files:
            logger.error(f"Requested file not found in dvc: {f_name}")
            logger.info(
                f"Use {colorize.blue('toolviper.utils.data.list_files()')} for available files."
            )
            missing_files.append(f_name)
            continue

        toolviper_files.get_file(f_name, full_file_path)
        if decompress and zipfile.is_zipfile(full_file_path):
            try:
                shutil.unpack_archive(
                    filename=str(full_file_path), extract_dir=str(full_file_path.parent)
                )
                os.remove(full_file_path)
            except Exception as e:
                logger.error(f"Failed to decompress {full_file_path}: {e}")

    if missing_files:
        logger.error(f"Could not download: {missing_files}")


class ToolviperDVCFiles:
    """
    Helper class for managing and displaying toolviper data.
    """

    def __init__(self) -> None:
        self._from_dvc()
        self.notebook_mode = is_notebook()

        if self.notebook_mode:
            try:
                import itables

                itables.init_notebook_mode()

            except ImportError:
                logger.debug("itables not found, falling back to standard display.")

    def __call__(self) -> pd.DataFrame | None:
        if not self.notebook_mode:
            print(self.dataframe)
            return None

        return self.dataframe

    def print(self) -> pd.DataFrame | None:
        """
        Display the dataframe using appropriate formatting.
        """
        if not self.notebook_mode:
            try:
                import tabulate

                print(
                    tabulate.tabulate(
                        self.dataframe,
                        showindex=False,
                        headers=self.dataframe.columns,
                    )
                )
            except ImportError:
                print(self.dataframe)

            return None

        return self.dataframe

    def get_file(self, f_name: str, full_file_path: str):
        return self.dvc_fs.get_file(f_name, full_file_path)

    def _load_dvc_file(self, name: str) -> dict:
        """Load <dvc_root>/<name>.dvc, parsed once per file."""
        dvc_path = _get_dvc_root_path().joinpath(name + ".dvc")
        with open(dvc_path) as f:
            dvc_file = yaml.safe_load(f) or {}
        return dvc_file

    def _from_dvc(self) -> "ToolviperDVCFiles":
        """
        Create a ToolviperDVCFiles instance from DVCFileSystem
        """
        dvc_root = _get_dvc_root_path()
        self.dvc_fs = dvc.api.DVCFileSystem(dvc_root)
        self.all_files = self.dvc_fs.find("/", detail=True, dvc_only=True)
        data = defaultdict(list)

        for _, meta in self.all_files.items():
            name = meta["dvc_info"]["name"]
            data["file"].append(name)

            for key, value in meta["dvc_info"].items():
                if key == "size":
                    try:
                        data[key].append(int(value))

                    except (ValueError, TypeError):
                        pass
                if key == "md5":
                    data["hash"].append(value)

            # --- extra metadata from the .dvc yaml file ---
            dvc_file = self._load_dvc_file(name)
            extra_meta = dvc_file.get("outs")[0].get("meta")
            if extra_meta:
                data["dtype"].append(extra_meta.get("dtype"))
                data["tags"].append(extra_meta.get("tags"))
            else:
                data["dtype"].append("")
                data["tags"].append("")

        self.dataframe = pd.DataFrame(data)


def list_files(truncate: int | None = None) -> pd.DataFrame | None:
    """
    List all files available in the cloudflare manifest.

    Parameters
    ----------
    truncate : int, optional
        Maximum number of rows to display. Defaults to None.
    """
    pd.set_option("display.max_rows", truncate)
    pd.set_option("display.colheader_justify", "left")

    toolviper_files = ToolviperDVCFiles()
    return toolviper_files.print()


def get_files() -> list[str]:
    """
    Get a list of all file names available in the cloudflare manifest.
    """
    toolviper_files = ToolviperDVCFiles()
    return list(
        meta["dvc_info"]["name"] for i, meta in toolviper_files.all_files.items()
    )


def get_file_info(file: str):
    table = ToolviperDVCFiles()
    return table.all_files["/" + file]


def verify(filename: str, folder: str):
    fullname = str(pathlib.Path(folder).joinpath(filename))

    if not pathlib.Path(folder).exists():
        raise FileNotFoundError
    file_info = get_file_info(filename)
    # Verify the downloaded file
    if not file_info["dvc_info"]["md5"] == calculate_checksum(fullname, "md5"):
        line_number = inspect.currentframe().f_back.f_lineno
        raise ChecksumError(
            message="Checksum verification failed.",
            filename=filename,
            folder=folder,
            line_number=line_number,
        )


@parameter.validate()
def get_file_size(path: str) -> dict[str, int]:
    """
    Get file sizes in bytes for all files in a given path.

    Parameters
    ----------
    path : str
        The directory path to scan.

    Returns
    -------
    dict
        A dictionary mapping file names to their sizes in bytes.
    """
    path_obj = pathlib.Path(path).resolve()
    if not path_obj.exists() or not path_obj.is_dir():
        logger.error(f"Path not found or is not a directory: {path}")
        return {}

    file_size_dict = {}
    for item in path_obj.rglob("*"):
        if item.is_file():
            file_size_dict[item.name] = item.stat().st_size

    return file_size_dict
