from collections import defaultdict
import os
import sys


# Step 1: MAP PHASE - each line of `find /` -> ("longest", (laptop, path))
def mapper(laptop, lines):
    mapped = []
    for line in lines:
        if line:
            mapped.append(("longest", (laptop, line)))
    return mapped


# REDUCE: keep only the longest path(s)
def reducer(pairs):
    result = defaultdict(list)
    for key, values in pairs:
        best = max(len(path) for laptop, path in values)
        result[key] = sorted({(laptop, path) for laptop, path in values
                              if len(path) == best})
    return result


if __name__ == "__main__":
    files = sys.argv[1:] or ["data/laptop1.txt", "data/laptop2.txt"]

    # Step 1: MAP PHASE (one mapper per laptop file)
    mapped = []
    for path in files:
        laptop = os.path.splitext(os.path.basename(path))[0]
        with open(path, encoding="utf-8", errors="replace") as f:
            mapped += mapper(laptop, f.read().splitlines())
    print("Mapped data:", len(mapped), "pairs")

    # Step 2: SHUFFLE & SORT PHASE - group by key
    grouped_data = defaultdict(list)
    for key, value in mapped:
        grouped_data[key].append(value)
    print("Shuffle & Sort:", {k: len(v) for k, v in grouped_data.items()}, "values per key")

    # Step 3: REDUCE PHASE
    final_result = reducer(grouped_data.items())
    for key, paths in final_result.items():
        print("Longest path(s):", len(paths[0][1]), "characters")
        for laptop, path in paths:
            print("  [%s] %s" % (laptop, path))
