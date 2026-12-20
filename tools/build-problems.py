#!/usr/bin/env python3
"""
Builds the problem set in problems/ : statements, limits and hidden tests.

Every expected output is computed by the reference solution written here, from
inputs made by a seeded random generator, so running this script again produces
exactly the same files. Run it from the repository root:

    python tools/build-problems.py            # writes problems/
    python tools/build-problems.py --out DIR  # writes somewhere else (used by the tests)
"""

import json
import os
import random
import shutil
import sys
from bisect import bisect_left
from collections import Counter

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'problems')


# ----------------------------------------------------------------- reference solutions

def solve_sum_of_two(inp):
    a, b = map(int, inp.split())
    return f"{a + b}\n"


def solve_max_subarray(inp):
    data = list(map(int, inp.split()))
    n, a = data[0], data[1:]
    best = cur = a[0]
    for x in a[1:]:
        cur = max(x, cur + x)
        best = max(best, cur)
    return f"{best}\n"


def solve_pair_sum_count(inp):
    data = list(map(int, inp.split()))
    n, k, a = data[0], data[1], data[2:]
    seen = Counter()
    count = 0
    for x in a:
        count += seen[k - x]
        seen[x] += 1
    return f"{count}\n"


def solve_islands(inp):
    lines = inp.split('\n')
    r, c = map(int, lines[0].split())
    grid = [list(lines[1 + i]) for i in range(r)]
    seen = [[False] * c for _ in range(r)]
    count = 0
    for i in range(r):
        for j in range(c):
            if grid[i][j] == '#' and not seen[i][j]:
                count += 1
                stack = [(i, j)]
                seen[i][j] = True
                while stack:
                    x, y = stack.pop()
                    for nx, ny in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1)):
                        if 0 <= nx < r and 0 <= ny < c and grid[nx][ny] == '#' and not seen[nx][ny]:
                            seen[nx][ny] = True
                            stack.append((nx, ny))
    return f"{count}\n"


def solve_lis(inp):
    data = list(map(int, inp.split()))
    a = data[1:]
    tails = []
    for x in a:
        p = bisect_left(tails, x)
        if p == len(tails):
            tails.append(x)
        else:
            tails[p] = x
    return f"{len(tails)}\n"


def solve_range_sum(inp):
    data = list(map(int, inp.split()))
    n, q = data[0], data[1]
    a = data[2:2 + n]
    pre = [0]
    for x in a:
        pre.append(pre[-1] + x)
    out = []
    idx = 2 + n
    for _ in range(q):
        l, r = data[idx], data[idx + 1]
        idx += 2
        out.append(str(pre[r] - pre[l - 1]))
    return "\n".join(out) + "\n"


# ----------------------------------------------------------------- input generators

def gen_sum_of_two(rng):
    cases = [(3, 5), (-7, 7), (10 ** 18, 10 ** 18), (-10 ** 18, -10 ** 18), (2147483647, 1), (0, 0)]
    for _ in range(4):
        cases.append((rng.randint(-10 ** 18, 10 ** 18), rng.randint(-10 ** 18, 10 ** 18)))
    return [f"{a} {b}\n" for a, b in cases]


def gen_max_subarray(rng):
    tests = ["5\n-2 1 -3 4 -1\n", "1\n-5\n", "3\n-3 -1 -2\n", "4\n1000000000 1000000000 1000000000 1000000000\n"]
    for n, lo, hi in [(10, -10, 10), (1000, -1000, 1000), (200000, -10 ** 9, 10 ** 9),
                      (200000, -9, 99)]:
        a = [rng.randint(lo, hi) for _ in range(n)]
        tests.append(f"{n}\n{' '.join(map(str, a))}\n")
    return tests


def gen_pair_sum_count(rng):
    tests = ["5 6\n1 5 3 3 2\n", "1 2\n1\n", "4 0\n0 0 0 0\n"]
    for n, k, lo, hi in [(100, 10, 0, 10), (5000, 0, -50, 50), (200000, 0, -5, 5),
                         (200000, 2, 1, 1), (200000, 1000, 0, 1000)]:
        a = [rng.randint(lo, hi) for _ in range(n)]
        tests.append(f"{n} {k}\n{' '.join(map(str, a))}\n")
    return tests


def gen_islands(rng):
    def grid_text(g):
        return f"{len(g)} {len(g[0])}\n" + "\n".join("".join(row) for row in g) + "\n"

    tests = [grid_text([list("##..#"), list("#...#"), list("..#.."), list("....#")]),
             grid_text([list(".")]), grid_text([list("#")])]
    for r, c, p in [(50, 50, 0.4), (300, 300, 0.45), (600, 600, 0.5)]:
        g = [['#' if rng.random() < p else '.' for _ in range(c)] for _ in range(r)]
        tests.append(grid_text(g))
    # one long snake: a single island that a naive recursive DFS must follow ~180,000 deep
    r = c = 600
    g = [['.'] * c for _ in range(r)]
    for i in range(0, r, 2):
        for j in range(c):
            g[i][j] = '#'
        g[i + 1 if i + 1 < r else i][c - 1 if (i // 2) % 2 == 0 else 0] = '#'
    tests.append(grid_text(g))
    g = [['#'] * 600 for _ in range(600)]
    tests.append(grid_text(g))
    return tests


def gen_lis(rng):
    tests = ["6\n10 9 2 5 3 7\n", "1\n42\n", "5\n5 4 3 2 1\n", "5\n1 1 1 1 1\n"]
    for n, lo, hi in [(1000, 1, 1000), (100000, 1, 10 ** 9), (100000, 1, 100)]:
        tests.append(f"{n}\n{' '.join(str(rng.randint(lo, hi)) for _ in range(n))}\n")
    tests.append(f"100000\n{' '.join(str(i * 2 + rng.randint(0, 3)) for i in range(100000))}\n")
    return tests


def gen_range_sum(rng):
    tests = ["5 3\n1 2 3 4 5\n1 5\n2 4\n3 3\n", "1 1\n-7\n1 1\n"]
    for n, q, lo, hi in [(100, 100, -100, 100), (100000, 100000, 10 ** 9 - 5, 10 ** 9)]:
        a = [rng.randint(lo, hi) for _ in range(n)]
        qs = []
        for _ in range(q):
            l = rng.randint(1, n)
            r = rng.randint(l, n)
            qs.append(f"{l} {r}")
        tests.append(f"{n} {q}\n{' '.join(map(str, a))}\n" + "\n".join(qs) + "\n")
    return tests


# ------------------------------------------------------------------------ statements

PROBLEMS = [
    {
        "id": "sum-of-two", "title": "Sum of Two", "difficulty": "easy",
        "timeLimitMs": 2000, "memoryLimitMb": 256, "solve": solve_sum_of_two, "gen": gen_sum_of_two,
        "statement": """Read two integers **a** and **b** and print **a + b**.

### Input
One line with two integers a and b (−10^18 ≤ a, b ≤ 10^18).

### Output
Print a + b.

### Example
Input:
```
3 5
```
Output:
```
8
```

*Watch the range: the answer does not fit in a 32-bit integer.*
"""
    },
    {
        "id": "max-subarray", "title": "Maximum Subarray Sum", "difficulty": "medium",
        "timeLimitMs": 2000, "memoryLimitMb": 256, "solve": solve_max_subarray, "gen": gen_max_subarray,
        "statement": """Given an array of **n** integers, find the largest possible sum of a non-empty contiguous subarray.

### Input
The first line contains n (1 ≤ n ≤ 2·10^5). The second line contains n integers a_i (|a_i| ≤ 10^9).

### Output
Print the maximum subarray sum.

### Example
Input:
```
5
-2 1 -3 4 -1
```
Output:
```
4
```
"""
    },
    {
        "id": "pair-sum-count", "title": "Pairs with Given Sum", "difficulty": "medium",
        "timeLimitMs": 2000, "memoryLimitMb": 256, "solve": solve_pair_sum_count, "gen": gen_pair_sum_count,
        "statement": """Count the pairs of positions **i < j** with **a_i + a_j = k**.

### Input
The first line contains n and k (1 ≤ n ≤ 2·10^5, |k| ≤ 2·10^9). The second line contains n integers a_i (|a_i| ≤ 10^9).

### Output
Print the number of pairs.

### Example
Input:
```
5 6
1 5 3 3 2
```
Output:
```
2
```
"""
    },
    {
        "id": "islands", "title": "Count the Islands", "difficulty": "medium",
        "timeLimitMs": 2000, "memoryLimitMb": 256, "solve": solve_islands, "gen": gen_islands,
        "statement": """A map has **r** rows and **c** columns. `#` is land and `.` is water. Two land cells belong to the same island if they share a side. Count the islands.

### Input
The first line contains r and c (1 ≤ r, c ≤ 600). Each of the next r lines contains c characters, `#` or `.`.

### Output
Print the number of islands.

### Example
Input:
```
4 5
##..#
#...#
..#..
....#
```
Output:
```
4
```

*One island can be very long: an iterative search, or a recursive one with enough stack, is needed.*
"""
    },
    {
        "id": "lis", "title": "Longest Increasing Subsequence", "difficulty": "hard",
        "timeLimitMs": 2000, "memoryLimitMb": 256, "solve": solve_lis, "gen": gen_lis,
        "statement": """Find the length of the longest **strictly** increasing subsequence of an array.

### Input
The first line contains n (1 ≤ n ≤ 10^5). The second line contains n integers a_i (1 ≤ a_i ≤ 10^9).

### Output
Print the length of the longest strictly increasing subsequence.

### Example
Input:
```
6
10 9 2 5 3 7
```
Output:
```
3
```
"""
    },
    {
        "id": "range-sum", "title": "Range Sum Queries", "difficulty": "easy",
        "timeLimitMs": 2000, "memoryLimitMb": 256, "solve": solve_range_sum, "gen": gen_range_sum,
        "statement": """Given an array of **n** integers, answer **q** queries: each asks for the sum of the elements from position l to position r (inclusive, 1-based).

### Input
The first line contains n and q (1 ≤ n, q ≤ 10^5). The second line contains n integers a_i (|a_i| ≤ 10^9). Each of the next q lines contains l and r (1 ≤ l ≤ r ≤ n).

### Output
Print the answer to each query on its own line.

### Example
Input:
```
5 3
1 2 3 4 5
1 5
2 4
3 3
```
Output:
```
15
9
3
```
"""
    },
]


def main():
    root = ROOT
    if '--out' in sys.argv:
        root = sys.argv[sys.argv.index('--out') + 1]
    if os.path.isdir(root):
        shutil.rmtree(root)
    for p in PROBLEMS:
        rng = random.Random(f"phoenix-judge:{p['id']}")
        folder = os.path.join(root, p['id'])
        tests_dir = os.path.join(folder, 'tests')
        os.makedirs(tests_dir)
        meta = {k: p[k] for k in ("title", "difficulty", "timeLimitMs", "memoryLimitMb")}
        with open(os.path.join(folder, 'problem.json'), 'w', newline='\n') as f:
            json.dump(meta, f, indent=2)
            f.write('\n')
        with open(os.path.join(folder, 'statement.md'), 'w', newline='\n', encoding='utf-8') as f:
            f.write(f"# {p['title']}\n\n{p['statement']}")
        inputs = p['gen'](rng)
        for i, text in enumerate(inputs, 1):
            name = f"{i:02d}"
            with open(os.path.join(tests_dir, f"{name}.in"), 'w', newline='\n') as f:
                f.write(text)
            with open(os.path.join(tests_dir, f"{name}.out"), 'w', newline='\n') as f:
                f.write(p['solve'](text))
        print(f"{p['id']}: {len(inputs)} tests")


if __name__ == '__main__':
    main()
