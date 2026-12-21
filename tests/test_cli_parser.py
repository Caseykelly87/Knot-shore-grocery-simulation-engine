"""Tests for the CLI argument parser surface."""

import pytest

from knot_shore.cli import DEFAULT_BACKFILL_DAYS, _build_parser


def _parse(args):
    return _build_parser().parse_args(args)


class TestRunSubcommand:
    def test_run_seed_defaults_to_the_chain_seed(self):
        args = _parse(["run"])
        assert args.seed is None  # resolved from the chain: reference-8 uses 42
        assert args.chain == "reference-8"


class TestBackfillSubcommand:
    def test_backfill_seed_defaults_to_the_chain_seed(self):
        args = _parse(["backfill"])
        assert args.seed is None
        assert args.chain == "reference-8"

    def test_backfill_days_defaults_to_canonical_window_length(self):
        args = _parse(["backfill"])
        assert args.days == DEFAULT_BACKFILL_DAYS

    def test_backfill_start_and_end_mutually_exclusive(self):
        with pytest.raises(SystemExit) as exc_info:
            _build_parser().parse_args([
                "backfill",
                "--start-date", "2025-07-01",
                "--end-date", "2025-12-31",
            ])
        assert exc_info.value.code != 0


class TestSeedValidation:
    @pytest.mark.parametrize("command", ["init", "run", "backfill"])
    def test_negative_seed_is_a_usage_error(self, command, capsys):
        with pytest.raises(SystemExit) as exc_info:
            _parse([command, "--seed", "-1"])
        assert exc_info.value.code == 2
        assert "non-negative" in capsys.readouterr().err


class TestMixWeights:
    @pytest.mark.parametrize("weight", ["nan", "inf", "-inf", "NaN", "Infinity"])
    def test_a_weight_that_is_not_finite_is_a_usage_error(self, weight, tmp_path, capsys):
        with pytest.raises(SystemExit) as exc_info:
            _parse([
                "generate-chain", "--stores", "4", "--output", str(tmp_path / "c"),
                "--mix", f"urban-dense={weight},value-market=1",
            ])
        assert exc_info.value.code == 2
        assert "positive weights" in capsys.readouterr().err


class TestHelpText:
    """Stage 2 reads only the bundled fixture; no command reads a database."""

    @pytest.mark.parametrize("command", ["run", "backfill"])
    def test_help_names_no_database_source(self, command, capsys):
        with pytest.raises(SystemExit) as exc_info:
            _parse([command, "--help"])
        assert exc_info.value.code == 0
        text = capsys.readouterr().out
        assert "--no-realism" in text
        assert "KNOT_SHORE_DB_URL" not in text
        assert "database" not in text.lower()

    def test_docstrings_name_no_database_source(self):
        from knot_shore import cli, output

        for function in (cli._run_pipeline, output.update_manifest):
            doc = function.__doc__ or ""
            assert "'database'" not in doc, function.__name__
            assert "DB is configured" not in doc, function.__name__


class TestDateArguments:
    @pytest.mark.parametrize(
        "argv",
        [
            ["run", "--date", "2024-13-01"],
            ["backfill", "--start-date", "July 1"],
            ["backfill", "--end-date", "2025-02-30"],
            ["reports", "--date", "yesterday"],
        ],
    )
    def test_bad_date_names_the_expected_format(self, argv, capsys):
        with pytest.raises(SystemExit) as exc_info:
            _parse(argv)
        assert exc_info.value.code == 2
        err = capsys.readouterr().err
        assert "expected a date as YYYY-MM-DD" in err
        assert "lambda" not in err


def test_rerun_on_existing_anchor_says_reports_were_skipped(tmp_path, capsys):
    from knot_shore.cli import main

    main(["init", "--output", str(tmp_path)])
    main(["run", "--date", "2025-03-05", "--output", str(tmp_path), "--no-realism"])
    capsys.readouterr()
    main(["run", "--date", "2025-03-05", "--output", str(tmp_path), "--no-realism"])
    assert "reports_skipped" in capsys.readouterr().out
