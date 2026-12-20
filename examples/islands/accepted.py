import sys

def main():
    data = sys.stdin.read().split()
    r, c = int(data[0]), int(data[1])
    grid = [bytearray(row, 'ascii') for row in data[2:2 + r]]
    islands = 0
    for i in range(r):
        for j in range(c):
            if grid[i][j] == 35:            # '#'
                islands += 1
                grid[i][j] = 46             # '.'
                stack = [(i, j)]
                while stack:
                    x, y = stack.pop()
                    for nx, ny in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1)):
                        if 0 <= nx < r and 0 <= ny < c and grid[nx][ny] == 35:
                            grid[nx][ny] = 46
                            stack.append((nx, ny))
    print(islands)

main()
