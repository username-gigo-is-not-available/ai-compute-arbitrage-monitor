import shutil

from config.dbt import DbtConfig


class DbtAdapter:
    def __init__(self, dbt_config: DbtConfig) -> None:
        self.dbt_config = dbt_config

    @property
    def dbt_bin_directory_path(self) -> str:
        return shutil.which("dbt") or "/home/airflow/.local/bin/dbt"

    @property
    def base_args(self) -> list[str]:
        return [
            "--project-dir",
            self.dbt_config.project_directory_path,
            "--profiles-dir",
            self.dbt_config.profiles_directory_path,
            "--target-path",
            self.dbt_config.target_directory_path,
        ]

    def base_flags(self) -> str:
        return " " + " ".join(self.base_args)

    def seed(self, tag: str) -> str:
        return f"{self.dbt_bin_directory_path} seed{self.base_flags()} --select {tag}"

    def run(self, tag: str) -> str:
        return f"{self.dbt_bin_directory_path} run{self.base_flags()} --select {tag}"

    def test(self, tag: str, exclude: str | None = None) -> str:
        exclude_flag = f" --exclude {exclude}" if exclude else ""
        return f"{self.dbt_bin_directory_path} test{self.base_flags()} --select {tag}{exclude_flag}"
