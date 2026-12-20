#include <bits/stdc++.h>
using namespace std;
int r, c; vector<string> g;
void dfs(int x, int y) {
    if (x < 0 || y < 0 || x >= r || y >= c || g[x][y] != '#') return;
    g[x][y] = '.';
    dfs(x + 1, y); dfs(x - 1, y); dfs(x, y + 1); dfs(x, y - 1);
}
int main() {
    cin >> r >> c; g.resize(r);
    for (auto &s : g) cin >> s;
    int cnt = 0;
    for (int i = 0; i < r; i++) for (int j = 0; j < c; j++) if (g[i][j] == '#') { cnt++; dfs(i, j); }
    cout << cnt << "\n";
}
