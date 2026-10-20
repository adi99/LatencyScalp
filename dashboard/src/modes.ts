// The engine's operating modes as the dashboard names them. The engine and
// ledger still record "shadow"; on the page it is paper trading, because
// shadow mode fills orders on a paper exchange and holds and exits positions.
const LABELS: Record<string, string> = {
  live: "Live",
  shadow: "Paper trading",
  replay: "Replay",
  unknown: "Unknown",
};

export const modeLabel = (mode?: string | null) =>
  (mode && LABELS[mode]) || (mode ? mode[0].toUpperCase() + mode.slice(1) : "Unknown");
