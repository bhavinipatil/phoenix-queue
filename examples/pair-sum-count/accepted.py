import sys
from collections import Counter

def main():
    data = sys.stdin.buffer.read().split()
    n, k = int(data[0]), int(data[1])
    seen = Counter()
    pairs = 0
    for i in range(2, 2 + n):
        x = int(data[i])
        pairs += seen[k - x]
        seen[x] += 1
    print(pairs)

main()
