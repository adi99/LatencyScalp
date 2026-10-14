import { test, expect, Page, WebSocketRoute } from "@playwright/test";

const empty = { items: [], total: 0, limit: 25, offset: 0 };
const snapshot = (sequence = 1) => ({
  sequence, observed_at: Date.now() / 1000, ledger_available: true,
  engine_online: false, mode: "shadow", trading_mode: "offline", ready: false,
  positions: [], positions_total: 0, orders: empty, trades: empty, feeds: {},
});
async function backend(page: Page) {
  const state = { expired: false, sockets: [] as WebSocketRoute[], commands: [] as any[], saves: [] as any[] };
  await page.routeWebSocket("**/api/stream", socket => {
    state.sockets.push(socket);
    socket.send(JSON.stringify(snapshot(state.sockets.length)));
  });
  await page.route("**/api/**", async route => {
    const req = route.request(), path = new URL(req.url()).pathname;
    if (state.expired) return route.fulfill({ status: 401, body: "Session expired" });
    let result: unknown = empty;
    if (path === "/api/snapshot") result = snapshot();
    else if (path === "/api/settings") {
      if (req.method() === "PUT") {
        state.saves.push(req.postDataJSON());
        return route.fulfill({ status: 409, body: "Settings changed in another session. Reload saved settings." });
      }
      result = {
        revision: "a", applied_revision: null, engine_online: false, reasons: [],
        values: { TRADING_VENUES: "kalshi", MIN_EDGE_THRESHOLD: .05, SPORTS_TO_MONITOR: [] },
        fields: { MIN_EDGE_THRESHOLD: { label: "Minimum edge", min: 0, max: 1, percent: true } },
        choices: {}, sports: [], overrides: [], invalid_overrides: [], environment_errors: [],
        environment_values: {}, venue_connections: {}, credentials: {}, connections: {},
      };
    } else if (path === "/api/operations") result = {
      supervisor_online: true, engine_online: false, commands: [], reasons: [], mode: "shadow",
    };
    else if (path === "/api/commands") {
      state.commands.push(req.postDataJSON());
      if (state.commands.length === 1) return route.abort("connectionreset");
      result = { id: state.commands[0].id, state: "requested" };
    }
    await route.fulfill({ json: result });
  });
  await page.goto("/");
  await expect(page.getByRole("button", { name: "Overview", exact: true })).toBeVisible();
  await expect.poll(() => state.sockets.length).toBe(1);
  return state;
}

test("expired session returns to login when the stream disconnects", async ({ page }) => {
  const state = await backend(page);
  state.expired = true;
  state.sockets[0].close();
  await expect(page.getByLabel("Dashboard access token")).toBeVisible();
  await expect(page.getByRole("button", { name: "Operations", exact: true })).toHaveCount(0);
});

test("interrupted command retries the identical ID and payload", async ({ page }) => {
  const state = await backend(page);
  await page.getByRole("button", { name: "Operations", exact: true }).click();
  await page.getByRole("button", { name: "Start engine paused" }).click();
  await expect(page.getByRole("button", { name: /Retry command/ })).toBeEnabled();
  await page.getByRole("button", { name: /Retry command/ }).click();
  await expect.poll(() => state.commands.length).toBe(2);
  expect(state.commands[1]).toEqual(state.commands[0]);
  await expect(page.getByRole("button", { name: /Retry command/ })).toHaveCount(0);
});

test("stream reconnect accepts a new server sequence baseline", async ({ page }) => {
  const state = await backend(page);
  state.sockets[0].send(JSON.stringify({ ...snapshot(99), engine_online: true, trading_mode: "before reconnect" }));
  await expect(page.getByText("before reconnect", { exact: true })).toBeVisible();
  state.sockets[0].close();
  await expect.poll(() => state.sockets.length).toBe(2);
  await expect(page.getByText("Engine offline", { exact: true })).toBeVisible();
  state.sockets[1].send(JSON.stringify({ ...snapshot(3), engine_online: true, ready: true }));
  await expect(page.getByText("Ready for entries", { exact: true })).toBeVisible();
});

test("settings conflict retains the draft and does not silently retry", async ({ page }) => {
  const state = await backend(page);
  await page.getByRole("button", { name: "Settings", exact: true }).click();
  await page.getByLabel(/Minimum edge/).fill("9");
  await page.getByRole("button", { name: "Save for next restart" }).click();
  await expect(page.getByText("Settings changed in another session. Reload saved settings.", { exact: true })).toBeVisible();
  await expect(page.getByLabel(/Minimum edge/)).toHaveValue("9");
  await expect(page.getByText("Unsaved changes", { exact: true })).toBeVisible();
  expect(state.saves).toHaveLength(1);
  expect(state.saves[0].revision).toBe("a");
});
