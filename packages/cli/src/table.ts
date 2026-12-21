export function table(headers: string[], rows: Cell[][]) {
  return inColumns([headers, ...rows]);
}

export function inColumns(lines: Cell[][]) {
  const widths: number[] = [];
  for (const line of lines) {
    for (const [column, cell] of line.entries()) widths[column] = Math.max(widths[column] ?? 0, String(cell).length);
  }
  return lines
    .map((line) =>
      line
        .map((cell, column) => (typeof cell === "number" ? String(cell).padStart(widths[column] ?? 0) : cell.padEnd(widths[column] ?? 0)))
        .join("  ")
        .trimEnd(),
    )
    .join("\n");
}

type Cell = number | string;
