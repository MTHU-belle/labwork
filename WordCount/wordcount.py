from collections import defaultdict
import re
import sys


# Step 1: MAP PHASE - each line -> list of (word, 1)
def mapper(lines):
    mapped = []
    for line in lines:
        for word in re.findall(r"[a-z0-9]+", line.lower()):
            mapped.append((word, 1))
    return mapped


# REDUCE: sum the counts of each word
def reducer(pairs):
    result = defaultdict(int)
    for word, count in pairs:
        result[word] += count
    return result


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "input.txt"
    with open(path, encoding="utf-8") as f:
        lines = f.read().splitlines()

    # Step 1: MAP PHASE
    mapped = mapper(lines)
    print("Mapped data: ", mapped)

    # Step 2: SHUFFLE & SORT PHASE
    # Group by key
    grouped_data = defaultdict(list)
    for word, count in sorted(mapped):
        grouped_data[word].append(count)

    print("Shuffle & Sort: ", dict(grouped_data))

    flattened = []
    for word, count_list in grouped_data.items():
        for count in count_list:
            flattened.append((word, count))

    print("Flattened data: ", flattened)

    # Step 3: REDUCE PHASE
    final_result = reducer(flattened)
    print("Word count: ", dict(final_result))
