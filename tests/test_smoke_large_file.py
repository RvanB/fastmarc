"""Smoke test on a real-world file. Skipped unless one is available (see conftest.large_marc_file)."""

from fastmarc import MARCReader


def test_large_file_smoke(large_marc_file):
    with open(large_marc_file, "rb") as f, MARCReader(f) as reader:
        n = len(reader)
        assert n > 0
        assert reader.get_seek_map()[0] == 0
        reader[n - 1]  # last record parses

        ids = reader.get_all_values("001")
        reader.add_index("001", kind="exact").add_index("035$a", kind="contains")
        for i in (0, n // 2, n - 1):
            if ids[i]:
                assert i in reader.lookup("001", ids[i][0])

        plain = MARCReader(f)
        assert reader.search("035$a", "(OCoLC)") == plain.search("035$a", "(OCoLC)")
        plain.close()
