import csv
import pathlib
from datetime import date

import pytest

from celus_nibbler import eat
from celus_nibbler.errors import NoParserMatchesHeuristics, TableException
from celus_nibbler.parsers.counter import c4
from celus_nibbler.reader import CsvReader


@pytest.mark.parametrize(
    "file,parser,heuristics,success,extras,months",
    (
        (
            "4/BR1-a.tsv",
            "static.counter4.BR1.Tabular",
            True,
            True,
            {
                "Institution_Name": "Celus University",
                "Created": "2020-01-01",
                "Reporting_Period": "2018-01-01 to 2018-12-31",
            },
            [date(2018, i, 1) for i in range(1, 13)],
        ),
        (
            "4/BR1-b.tsv",
            "static.counter4.BR1.Tabular",
            False,
            True,
            {},
            [date(2018, i, 1) for i in range(1, 13)],
        ),
        ("4/BR1-b.tsv", "static.counter4.BR1.Tabular", True, False, {}, None),
        (
            "4/BR1-empty1.tsv",
            "static.counter4.BR1.Tabular",
            True,
            True,
            {
                "Institution_Name": "Celus University",
                "Created": "2020-01-01",
                "Reporting_Period": "2018-01-01 to 2018-12-31",
            },
            [date(2018, i, 1) for i in range(1, 13)],
        ),
        (
            "4/BR1-empty2.tsv",
            "static.counter4.BR1.Tabular",
            True,
            True,
            {
                "Institution_Name": "Celus University",
                "Created": "2020-01-01",
                "Reporting_Period": "2018-01-01 to 2018-12-31",
            },
            [date(2018, i, 1) for i in range(1, 13)],
        ),
        (
            "4/BR1-empty_values.csv",
            "static.counter4.BR1.Tabular",
            True,
            True,
            {
                "Institution_Name": "Celus University",
                "Created": "2020-01-01",
                "Reporting_Period": "2018-01-01 to 2018-12-31",
            },
            [date(2018, i, 1) for i in range(1, 13)],
        ),
        (
            "4/BR2-a.tsv",
            "static.counter4.BR2.Tabular",
            True,
            True,
            {
                "Institution_Name": "Celus University",
                "Created": "2020-01-01",
                "Reporting_Period": "2017-01-01 to 2017-12-31",
            },
            [date(2017, i, 1) for i in range(1, 13)],
        ),
        (
            "4/BR2-b.tsv",
            "static.counter4.BR2.Tabular",
            False,
            True,
            {},
            [date(2017, i, 1) for i in range(1, 13)],
        ),
        ("4/BR2-b.tsv", "static.counter4.BR2.Tabular", True, False, {}, None),
        (
            "4/BR3-a.tsv",
            "static.counter4.BR3.Tabular",
            True,
            True,
            {
                "Institution_Name": "Celus University",
                "Created": "2022-04-01",
                "Reporting_Period": "2022-03-01 to 2022-03-31",
            },
            [date(2022, 3, 1)],
        ),
        ("4/BR3-b.tsv", "static.counter4.BR3.Tabular", False, True, {}, [date(2022, 3, 1)]),
        ("4/BR3-b.tsv", "static.counter4.BR3.Tabular", True, False, {}, None),
        (
            "4/DB1-a.tsv",
            "static.counter4.DB1.Tabular",
            True,
            True,
            {
                "Institution_Name": "My Library",
                "Created": "2022-04-01",
                "Reporting_Period": "2022-03-01 to 2022-03-31",
            },
            [date(2022, 3, 1)],
        ),
        ("4/DB1-b.tsv", "static.counter4.DB1.Tabular", False, True, {}, [date(2022, 3, 1)]),
        ("4/DB1-b.tsv", "static.counter4.DB1.Tabular", True, False, {}, None),
        (
            "4/DB2-a.tsv",
            "static.counter4.DB2.Tabular",
            True,
            True,
            {
                "Institution_Name": "My Library",
                "Created": "2012-07-01",
                "Reporting_Period": "2012-01-01 to 2012-06-30",
            },
            [date(2012, i, 1) for i in range(1, 7)],
        ),
        (
            "4/DB2-b.tsv",
            "static.counter4.DB2.Tabular",
            False,
            True,
            {},
            [date(2012, i, 1) for i in range(1, 7)],
        ),
        ("4/DB2-b.tsv", "static.counter4.DB2.Tabular", True, False, {}, None),
        (
            "4/PR1-a.tsv",
            "static.counter4.PR1.Tabular",
            True,
            True,
            {
                "Institution_Name": "My library",
                "Created": "2022-04-01",
                "Reporting_Period": "2022-03-01 to 2022-03-31",
            },
            [date(2022, 3, 1)],
        ),
        ("4/PR1-b.tsv", "static.counter4.PR1.Tabular", False, True, {}, [date(2022, 3, 1)]),
        ("4/PR1-b.tsv", "static.counter4.PR1.Tabular", True, False, {}, None),
        (
            "4/PR1-c.tsv",
            "static.counter4.PR1.Tabular",
            True,
            True,
            {
                "Institution_Name": "My library",
                "Created": "2022-04-01",
                "Reporting_Period": "2022-03-01 to 2022-03-31",
            },
            [date(2022, 3, 1)],
        ),
        (
            "4/JR1-a.tsv",
            "static.counter4.JR1.Tabular",
            True,
            True,
            {
                "Institution_Name": "My Library",
                "Created": "2022-04-01",
                "Reporting_Period": "2022-03-01 to 2022-03-31",
            },
            [date(2022, 3, 1)],
        ),
        ("4/JR1-b.tsv", "static.counter4.JR1.Tabular", False, True, {}, [date(2022, 3, 1)]),
        ("4/JR1-b.tsv", "static.counter4.JR1.Tabular", True, False, {}, None),
        (
            "4/JR1-d.csv",
            "static.counter4.JR1.Tabular",
            True,
            True,
            {
                "Institution_Name": "MyOrg",
                "Created": "1/1/2023",
                "Reporting_Period": "2022-01-01 to 2022-12-31",
            },
            [date(2022, i, 1) for i in range(1, 13)],
        ),
        (
            "4/JR1a-a.tsv",
            "static.counter4.JR1a.Tabular",
            True,
            True,
            {
                "Institution_Name": "My Library",
                "Created": "2021-01-01",
                "Reporting_Period": "2020-01-01 to 2020-09-30",
            },
            [date(2020, i, 1) for i in range(1, 10)],
        ),
        (
            "4/JR1a-b.tsv",
            "static.counter4.JR1a.Tabular",
            False,
            True,
            {},
            [date(2020, i, 1) for i in range(1, 10)],
        ),
        ("4/JR1a-b.tsv", "static.counter4.JR1a.Tabular", True, False, {}, None),
        (
            "4/JR1GOA-a.tsv",
            "static.counter4.JR1GOA.Tabular",
            True,
            True,
            {
                "Institution_Name": "My Library",
                "Created": "2022-04-01",
                "Reporting_Period": "2022-03-01 to 2022-03-31",
            },
            [date(2022, 3, 1)],
        ),
        ("4/JR1GOA-b.tsv", "static.counter4.JR1GOA.Tabular", False, True, {}, [date(2022, 3, 1)]),
        ("4/JR1GOA-b.tsv", "static.counter4.JR1GOA.Tabular", True, False, {}, None),
        (
            "4/JR2-a.tsv",
            "static.counter4.JR2.Tabular",
            True,
            True,
            {
                "Institution_Name": "My Library",
                "Created": "2022-04-01",
                "Reporting_Period": "2022-03-01 to 2022-03-31",
            },
            [date(2022, 3, 1)],
        ),
        ("4/JR2-b.tsv", "static.counter4.JR2.Tabular", False, True, {}, [date(2022, 3, 1)]),
        ("4/JR2-b.tsv", "static.counter4.JR2.Tabular", True, False, {}, None),
        (
            "4/MR1-a.tsv",
            "static.counter4.MR1.Tabular",
            True,
            True,
            {
                "Institution_Name": "My Library",
                "Created": "2020-11-10",
                "Reporting_Period": "2018-01-01 to 2018-12-31",
            },
            [date(2018, i, 1) for i in range(1, 13)],
        ),
        (
            "4/MR1-b.tsv",
            "static.counter4.MR1.Tabular",
            False,
            True,
            {},
            [date(2018, i, 1) for i in range(1, 13)],
        ),
        ("4/MR1-b.tsv", "static.counter4.MR1.Tabular", True, False, {}, None),
    ),
)
def test_success(file, parser, heuristics, success, extras, months):
    source_path = pathlib.Path(__file__).parent / "data/counter" / file
    output_path = pathlib.Path(__file__).parent / "data/counter" / f"{file}.out"

    poop = eat(source_path, "Platform1", parsers=[parser], use_heuristics=heuristics)[0]

    if not success:
        assert isinstance(poop, NoParserMatchesHeuristics)
        return

    assert poop.extras == extras
    assert poop.get_months() == [months]
    assert poop.parser.name == parser

    with output_path.open() as f:
        reader = csv.reader(f)

        for record in poop.records():
            assert next(reader) == list(record.as_csv()), "Compare lines"

        with pytest.raises(StopIteration):
            assert next(reader) is None, "No more date present in the file"


@pytest.mark.parametrize(
    "file,exception",
    [
        (
            "4/errors/BR1-wrong_months1.tsv",
            TableException(reason="no-counter-header-found", sheet=0),
        ),
        (
            "4/errors/BR1-wrong_months2.tsv",
            TableException(reason="no-counter-header-found", sheet=0),
        ),
    ],
)
def test_error(file, exception):
    source_path = pathlib.Path(__file__).parent / "data/counter" / file
    poop = eat(source_path, "Platform1", check_platform=False)[0]
    with pytest.raises(type(exception)) as exc:
        list(poop.records())
    assert exc.value == exception


C4_MESSY_HEADER = "\n" * 7 + "Journal,Jan-2020,Feb-2020\nX,1,2\n"


@pytest.mark.parametrize(
    "parser_class",
    [c4.BR1, c4.BR2, c4.BR3, c4.DB1, c4.DB2, c4.PR1, c4.JR1, c4.JR1a, c4.JR1GOA, c4.JR2, c4.MR1],
)
def test_analyze_messy_header(tmp_path, parser_class):
    """analyze() and get_extras() should never raise an exception"""
    path = tmp_path / "messy.csv"
    path.write_text(C4_MESSY_HEADER)
    sheet = CsvReader(path)[0]

    parser = parser_class(sheet, "Platform1")
    assert parser.analyze() == [{"code": "report-name-not-in-header"}]
    assert isinstance(parser.get_extras(), dict)


def test_eat_messy_header(tmp_path):
    path = tmp_path / "messy.csv"
    path.write_text(C4_MESSY_HEADER)

    poop = eat(path, "Platform1", parsers=[r"static\.counter4\..*"])[0]
    assert isinstance(poop, NoParserMatchesHeuristics)
    assert poop.parsers_info["static.counter4.JR1.Tabular"] == [
        {"code": "report-name-not-in-header"}
    ]
