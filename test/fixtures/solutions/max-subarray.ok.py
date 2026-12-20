import sys
def main():
    data = sys.stdin.buffer.read().split()
    n = int(data[0])
    best = cur = int(data[1])
    for i in range(2, n + 1):
        x = int(data[i])
        cur = x if cur + x < x else cur + x
        if cur > best:
            best = cur
    print(best)
main()
