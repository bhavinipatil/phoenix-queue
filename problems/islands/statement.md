# Count the Islands

A map has **r** rows and **c** columns. `#` is land and `.` is water. Two land cells belong to the same island if they share a side. Count the islands.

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
