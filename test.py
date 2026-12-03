"""Scratch script: try searches against a local MARC file (not part of the test suite)."""

from fastmarc import MARCReader

with open("CUY.UCB_serials_test_combined.mrc", "rb") as f, MARCReader(f) as reader:
    reader.add_index("245$a", kind="contains")
    print(f"Loaded {len(reader)} records")

    for term in ["music"]:
        positions = reader.search("245$a", term)
        print(f"{term!r}: {len(positions)} matches")
        for i in positions[:10]:
            print(f"  {i}: {reader[i]['245']['a'][:80]}")
