from lakeshore.query import EXAMPLES, render


def test_render_lines_up_and_cuts_long_results():
    text = render(["a", "long_name"], [(1, None), (22, "x")] * 30, limit=3)
    lines = text.splitlines()
    assert lines[0].startswith("a   long_name")
    assert lines[-1] == "... 57 more rows"


def test_examples_are_read_only_sql():
    for sql in EXAMPLES.values():
        assert sql.strip().lower().startswith("select")
