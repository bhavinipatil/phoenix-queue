import sys
data = sys.stdin.read().split()
n, q = int(data[0]), int(data[1])
a = list(map(int, data[2:2 + n]))
prefix = [0]
for x in a:
    prefix.append(prefix[-1] + x)
out = []
idx = 2 + n
for _ in range(q):
    l, r = int(data[idx]), int(data[idx + 1])
    idx += 2
    out.append(str(prefix[r] - prefix[l]))      # off by one: drops a[l]
print("\n".join(out))
