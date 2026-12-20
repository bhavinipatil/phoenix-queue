import sys
sys.setrecursionlimit(10000)
r, c = map(int, sys.stdin.readline().split())
g = [list(sys.stdin.readline().strip()) for _ in range(r)]
def dfs(x, y):
    if x < 0 or y < 0 or x >= r or y >= c or g[x][y] != '#':
        return
    g[x][y] = '.'
    dfs(x + 1, y); dfs(x - 1, y); dfs(x, y + 1); dfs(x, y - 1)
cnt = 0
for i in range(r):
    for j in range(c):
        if g[i][j] == '#':
            cnt += 1
            dfs(i, j)
print(cnt)
