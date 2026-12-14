"""A serialised table as the audit reads it, through nspond_tables: the one reader of the
format `nspond_tables.serialize` writes (` | ` between cells, `#` a header cell, `<N:` a colspan,
`^N:` a rowspan, `~` a cell a rowspan covers).

Header rows are rows of header cells, and the unmarked rows `read.header_cells` takes for a
header (an `x | y | z` row under a marked one, or the leading text rows of a table that marks
none);
coordinates are `read.printed_points` over `read.coordinate_blocks`. Everything in
`table_audit` that reads a table's rows, cells, header or coordinates reads them from here.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from typing import List, Optional, Sequence, Tuple

from nspond_tables import grid as grids
from nspond_tables import read

Row = Sequence[grids.Placed]


@dataclass(frozen=True)
class Table:
    rows: Tuple[Tuple[grids.Placed, ...], ...]
    header: Tuple[grids.Placed, ...]
    #: Rows below the header, banners included, top to bottom.
    body: Tuple[Tuple[grids.Placed, ...], ...]
    #: `read.coordinate_blocks`: (first, last) column of each block, left to right.
    blocks: Tuple[Tuple[int, int], ...]
    width: int
    points: Tuple[Tuple[float, float, float], ...]
    #: `read.axis_blocks`: the x, y, z columns of every block the header names, filled or not.
    named: Tuple[Tuple[int, int, int], ...] = ()

    @property
    def triples(self) -> List[Tuple[int, int]]:
        """The blocks of three cells (x, y, z), not the columns of packed triples."""
        return [b for b in self.blocks if b[1] > b[0]]

    @property
    def block_count(self) -> int:
        """Side-by-side coordinate blocks: those the header names (a contrast with no peaks
        still names its x, y, z), else those found in the body."""
        return max(len(self.named), len(self.triples))

    @property
    def stated(self) -> set:
        """Every point the table states: its blocks' points, the numbers under each x, y, z the
        header names, whatever their unit (qxo62jp67h4b's decimal MNI columns), and any whole
        triple one body cell holds (jjmbo5oyh6kk, s25hupkrbopu: columns of packed triples
        `coordinate_blocks` leaves out)."""
        named = [p for row in self.body for x, _, z in self.named
                 for p in read.block_points(row, (x, z), self.width)]
        packed = [t for row in self.body for p in row if not p.cell.is_filler
                  for t in read.triples_in(p.cell.text)]
        return set(self.points) | {tuple(round(v, 1) for v in p) for p in named + packed}

    @property
    def header_text(self) -> str:
        return " ".join(p.cell.text for p in self.header if p.cell.text.strip()).lower()

    def column_text(self, col: int) -> str:
        """The header cells that start at `col`, lowercased: a spanning cell names its first
        column only, so the second column of a `<2:z` cell is not a z column."""
        return " ".join(p.cell.text for p in self.header if p.col == col).lower()

    def banner(self, row: Row) -> bool:
        return read.is_section(row, self.width)

    @property
    def data(self) -> List[Row]:
        """Body rows that are not banners."""
        return [r for r in self.body if not self.banner(r)]


def texts(row: Row) -> List[str]:
    """The row's cells as printed, `~` where a rowspan covers one."""
    return [p.cell.text for p in row]


def cell_at(row: Row, col: int) -> str:
    """The text of the cell that starts at `col`, "" when none does or a rowspan covers it."""
    return next((p.cell.text for p in row if p.col == col and not p.cell.is_filler), "")


def value(text: str) -> Optional[float]:
    """A cell as a number: the whole cell (`grid.as_number`), else its first number
    (`5.5 (0.3)`)."""
    v = grids.as_number(text)
    if v is not None:
        return v
    found = read.numbers_in(text)
    return found[0] if found else None


def in_blocks(table: Table, col: int) -> bool:
    return any(first <= col <= last for first, last in table.blocks)


@lru_cache(maxsize=256)
def parse(serialised: str) -> Table:
    grid = grids.parse(serialised or "")
    rows = tuple(tuple(r) for r in grid.resolve() if r)
    # Header rows: rows of nothing but header cells, and the unmarked rows that stand in for
    # them. A row label marked as a header cell (`#Calculation | -8 | 8 | 52`) is body.
    standing_in = {p.row for p in read.header_cells(grid) if not p.cell.header}
    heads = {r[0].row for r in rows if grids.is_header_row(r)} | standing_in
    header = tuple(p for r in rows if r[0].row in heads for p in r
                   if not p.cell.is_filler and p.cell.text.strip())
    body = tuple(tuple(r) for r in grid.body_rows() if r and r[0].row not in standing_in)
    blocks = tuple(read.coordinate_blocks(grid))
    pairs = {b: b[0] == b[1] and read.names_coordinates(grid, b[0]) for b in blocks}
    width = grid.width()
    points = tuple(tuple(round(v, 1) for v in point) for row in body for b in blocks
                   for point in read.block_points(row, b, width, pairs[b]))
    return Table(rows, header, body, blocks, width, points,
                 tuple(read.axis_blocks(grid)))
