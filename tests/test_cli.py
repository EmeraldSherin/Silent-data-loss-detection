"""
Unit and Integration Tests for Unified CLI (cli.py).

Tests:
1. Parser construction and subcommands.
2. Status command execution.
3. Pipeline run command execution with isolated/unique run ID.
4. Root cause diagnose command.
5. Time-to-threshold forecast command.
6. Lineage attribute trace command.
7. Lineage run impact command.
"""

from __future__ import annotations

import argparse
import sys
import uuid
from unittest.mock import MagicMock
import pytest

from cli import (
    build_parser,
    cmd_status,
    cmd_run,
    cmd_diagnose,
    cmd_forecast,
    cmd_lineage,
)


class TestCLIParser:
    @pytest.fixture(autouse=True)
    def setup_run_id(self):
        self.test_run_id = f"CLI_TEST_RUN_{uuid.uuid4().hex[:8].upper()}"

    def test_parser_construction(self):
        parser = build_parser()
        assert parser.prog == "cli.py"

        # Verify supported subcommands
        subcommands = [action.choices.keys() for action in parser._actions if action.choices]
        all_choices = set().union(*subcommands)
        assert "status" in all_choices
        assert "run" in all_choices
        assert "diagnose" in all_choices
        assert "forecast" in all_choices
        assert "lineage" in all_choices

    def test_status_command(self, tmp_path):
        db = tmp_path / "cli_status.db"
        from destination.storage import SQLiteDestinationStorage
        SQLiteDestinationStorage(db_path=db)
        args = argparse.Namespace(database=str(db))
        code = cmd_status(args)
        assert code == 0

    def test_run_command_clean(self, tmp_path):
        db = tmp_path / "cli_run.db"
        args = argparse.Namespace(
            dataset="canonical_hospital_directory",
            sample_size=5,
            mode="CLEAN",
            loss_pct=0.0,
            district=None,
            run_id=self.test_run_id,
            database=str(db),
        )
        code = cmd_run(args)
        assert code == 0

    def test_diagnose_command(self, tmp_path):
        db = tmp_path / "cli_diag.db"
        cmd_run(argparse.Namespace(
            dataset="canonical_hospital_directory",
            sample_size=20,
            mode="TRUNCATION_LOSS",
            loss_pct=10.0,
            district=None,
            run_id=self.test_run_id,
            database=str(db),
        ))
        args = argparse.Namespace(run_id=self.test_run_id, database=str(db))
        code = cmd_diagnose(args)
        assert code == 0

    def test_forecast_command(self, tmp_path):
        db = tmp_path / "cli_forecast.db"
        from destination.storage import SQLiteDestinationStorage
        SQLiteDestinationStorage(db_path=db)
        args = argparse.Namespace(
            horizon=10,
            dataset="canonical_hospital_directory",
            database=str(db),
        )
        code = cmd_forecast(args)
        assert code == 0

    def test_lineage_attribute_command(self):
        args = argparse.Namespace(attr="coordinates", run_id=None)
        code = cmd_lineage(args)
        assert code == 0

    def test_lineage_run_command(self, tmp_path):
        db = tmp_path / "cli_lineage.db"
        cmd_run(argparse.Namespace(
            dataset="canonical_hospital_directory",
            sample_size=20,
            mode="TRUNCATION_LOSS",
            loss_pct=10.0,
            district=None,
            run_id=self.test_run_id,
            database=str(db),
        ))
        args = argparse.Namespace(attr=None, run_id=self.test_run_id, database=str(db))
        code = cmd_lineage(args)
        assert code == 0
