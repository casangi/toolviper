import os
import pathlib
import shutil
import tempfile

import toolviper
import toolviper.utils.logger as logger


class TestToolViperDownload:
    @classmethod
    def setup_class(cls):
        """setup any state specific to the execution of the given test class
        such as fetching test data"""
        os.putenv(
            "DVC_METADATA_DIR",
            str(pathlib.Path(__file__).parent.resolve().joinpath("../")),
        )
        pass

    @classmethod
    def teardown_class(cls):
        """teardown any state that was previously setup with a call to setup_class
        such as deleting test data"""
        # cls.client.shutdown()
        pass

    def setup_method(self):
        """setup any state specific to all methods of the given class"""
        tempdir = tempfile.mkdtemp()
        self.path = pathlib.Path(tempdir)

    def teardown_method(self):
        """teardown any state that was previously setup for all methods of the given class"""
        shutil.rmtree(str(self.path), ignore_errors=True)

    def test_download_verification(self):

        # Only test the first two for now.
        files = [
            "measurement_set/ea25_cal_small_after_fixed.split.ms.zip",
            "measurement_set/ea25_cal_small_before_fixed.split.ms.zip",
        ]
        toolviper.utils.data.download(
            file=files, folder=str(self.path), decompress=False
        )

        for file in files:
            toolviper.utils.data.verify(filename=file, folder=self.path)

    def test_download_folder(self):
        file = toolviper.utils.data.get_files()[0]
        file_final = file
        if file[-4:] == ".zip":
            file_final = file[:-4]
        toolviper.utils.data.download(file=file, folder=str(self.path))

        assert self.path.joinpath(file_final).exists()

    def test_download_overwrite(self):
        file = toolviper.utils.data.get_files()[0]
        file_final = file
        if file[-4:] == ".zip":
            file_final = file[:-4]
        file_path = self.path.joinpath(file_final)

        # Download first time
        toolviper.utils.data.download(file=file, folder=str(self.path), overwrite=True)
        original_file_timestamp = file_path.stat().st_mtime

        file_path.touch(exist_ok=True)
        # Download second time
        toolviper.utils.data.download(file=file, folder=str(self.path), overwrite=True)
        final_file_timestamp = file_path.stat().st_mtime

        assert original_file_timestamp != final_file_timestamp

    def test_download_decompress(self):
        file = "measurement_set/ea25_cal_small_after_fixed.split.ms"

        toolviper.utils.data.download(
            file=f"{file}.zip", folder=str(self.path), decompress=False, overwrite=True
        )

        # Check that the zip file exists
        assert self.path.joinpath(f"{file}.zip").exists()

        # Check that folder does not exist
        assert self.path.joinpath(file).exists() is False

        # Check that file isn't a folder
        assert self.path.joinpath(file).is_dir() is False

    def test_get_file_size(self):
        file = toolviper.utils.data.get_files()[0]

        toolviper.utils.data.download(
            file=file, folder=str(self.path), overwrite=True, decompress=False
        )
        size_from_dvc = toolviper.utils.data.get_file_info(file=file)["size"]
        file_size_dict = toolviper.utils.data.get_file_size(path=str(self.path))
        assert file_size_dict[pathlib.Path(file).name] == size_from_dvc

    def test_private_print_file_queue(self):
        from toolviper.utils.data.cloudflare import _print_file_queue

        try:
            _print_file_queue(files="")

        except AssertionError:
            logger.info("Failure test passed!")
            return None

        # If the error isn't as expected, fail the test.
        raise AssertionError()
