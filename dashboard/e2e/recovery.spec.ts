import { test, expect, Page, WebSocketRoute } from "@playwright/test";

const empty = { items: [], total: 0, limit: 25, offset: 0 };

test("settings review and incident recovery stay explicit on desktop and mobile", async ({page}) => {
  const state = await backend(page);
  await page.getByRole('button', {name: 'Setup', exact: true}).click();
  await page.getByLabel(/Minimum edge/).fill('6');
  await expect(page.getByRole('region', {name: 'Review settings changes'})).toContainText('5% → 6%');
  await expect(page.getByRole('region', {name: 'Restart checklist'})).toContainText('Uncertain orders: Unknown');
  await page.screenshot({path: 'test-results/settings-review-desktop.png', fullPage: true});
  page.once('dialog', dialog => dialog.accept());
  await page.route('**/api/incidents', route => route.fulfill({json: {
    current: [{venue: 'kalshi', code: 'books', state: 'blocked', effect: 'Stale books; new entries blocked.', observed_at: new Date().toISOString()}],
    events: [{id: 1, venue: 'kalshi', code: 'feed', state: 'healthy', recovery: 'Recovered', effect: 'Connection restored; reconciliation still required.', time: new Date().toISOString()}], retained_events: 1,
    commands: [{id: 'test-command', action: 'pause', mode: 'live', state: 'requested', created_at: new Date().toISOString(), updated_at: new Date().toISOString()}],
  }}));
  await page.route('**/api/diagnostics', route => route.fulfill({json: {format: 'latencyscalp-diagnostics-v1', omitted: ['Credentials']}}));
  // Incidents is reached through Analytics; this test does not need a performance report.
  await page.route('**/api/analytics?**', route => route.fulfill({status: 503, body: 'Historical analytics unavailable'}));
  await page.getByRole('button', {name: 'Analytics', exact: true}).click();
  await expect(page.getByText('Historical analytics unavailable')).toBeVisible();
  await page.getByRole('button', {name: 'Incidents', exact: true}).click();
  await expect(page.getByText(/Request acknowledged; queued, not completed/)).toBeVisible();
  await expect(page.getByText(/BLOCKED · Stale books/)).toBeVisible();
  const download = page.waitForEvent('download');
  await page.getByRole('button', {name: 'Download redacted diagnostic bundle'}).click();
  expect((await download).suggestedFilename()).toBe('latencyscalp-diagnostics.json');
  await page.screenshot({path: 'test-results/incidents-desktop.png', fullPage: true});
  await page.setViewportSize({width: 390, height: 844});
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.screenshot({path: 'test-results/incidents-mobile.png', fullPage: true});
  expect(state.commands).toHaveLength(0);
});

test("Kalshi bankroll graph and daily balances remain scoped and fit mobile", async ({page}) => {
  const state = await backend(page);
  const points = ['2026-10-15', '2026-10-16', '2026-10-18'].map((day, i) => ({
    venue: 'kalshi', mode: 'live', day, as_of: `${day}T12:00:00Z`, cash: String(100 + i * 5), holdings: '20', equity: String(120 + i * 5),
  }));
  state.sockets[0].send(JSON.stringify({...snapshot(50), engine_online: true, mode: 'live', engine_observed_at: Date.now() / 1000,
    bankroll_history: {start: '2026-07-21', end: '2026-10-18', points}}));
  await page.getByLabel('Performance mode scope').selectOption('live');
  const section = page.getByRole('region', {name: 'Kalshi bankroll history'});
  await expect(section.getByLabel('Kalshi live bankroll')).toContainText('$130.00');
  await expect(section.getByRole('img')).toHaveCount(1);
  await section.getByText('Daily balances (3 days)').first().click();
  await expect(section.getByRole('cell', {name: '2026-10-18', exact: true}).first()).toBeVisible();
  await section.screenshot({path: 'test-results/bankroll-desktop.png'});
  await page.setViewportSize({width: 390, height: 844});
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await section.screenshot({path: 'test-results/bankroll-mobile.png'});
  await page.getByLabel('Performance mode scope').selectOption('shadow');
  await expect(section.getByText(/No Kalshi account bankroll for/)).toBeVisible();
  await expect(section.getByRole('img')).toHaveCount(0);
  expect(state.commands).toHaveLength(0);
});

test("Overview keeps live P&L separate from all-mode accounting on desktop and mobile", async ({page}) => {
  const state = await backend(page);
  const result = (value: string) => ({realized_exit_pnl: value, exit_count: 30, accounted_exits: 29, recent_exits: []});
  state.sockets[0].send(JSON.stringify({...snapshot(40), engine_online: true, mode: 'live',
    pnl_scopes: {all: result('52.50'), live: result('2.50'), shadow: result('50.00')},
    daily_pnl: '52.50', daily_accounting_count: 30, accounting_day: '2026-10-18', accounting_at: '2026-10-18T12:00:00Z',
    account_equity: {value: '1234.56', mode: 'live', as_of: '2026-10-18T12:00:00Z', reconciliation_status: 'completed'}}));
  await expect(page.getByLabel('Daily ledger P&L')).toContainText('$52.50');
  await page.getByLabel('Performance mode scope').selectOption('live');
  await expect(page.getByLabel('Realized exit P&L', {exact: true})).toContainText('$2.50');
  await expect(page.getByLabel('Daily ledger P&L')).toContainText('no mode breakdown');
  await expect(page.getByLabel('Account equity', {exact: true})).toContainText('LIVE Kalshi account');
  await page.screenshot({path: 'test-results/pnl-desktop.png', fullPage: true});
  await page.setViewportSize({width: 390, height: 844});
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.getByLabel('Performance mode scope').selectOption('shadow');
  await expect(page.getByLabel('Realized exit P&L', {exact: true})).toContainText('$50.00');
  await expect(page.getByLabel('Account equity', {exact: true})).not.toContainText('$1,234.56');
  await page.screenshot({path: 'test-results/pnl-mobile.png', fullPage: true});
  expect(state.commands).toHaveLength(0);
});

test("opportunity evidence and same-game exposure remain explicit on desktop and mobile", async ({ page }) => {
  const state = await backend(page);
  await page.route("**/api/opportunities**", route => route.fulfill({json: new URL(route.request().url()).searchParams.has('id') ? {
    id: 'signal:s1', kind: 'signal', stages: ['Alert received', 'Market matched', 'Edge checked', 'Order queued', 'Order sent', 'Fill received', 'Position exited'].map((label, i) => ({label, time: [1, 6].includes(i) ? null : Date.now() / 1000})),
    source_age_ms: 620, source_age_note: 'Cross-clock measurement includes source rounding.', fair_probability: .7, decision_book: {bid: 51, ask: 52},
    execution_values: [{expected_net_dollars: 2.4, conditional_net_dollars: 4.8}],
    reasons: [], orders: [{id: 'order-1', action: 'buy', status: 'filled', quantity: '10', filled_quantity: '10', price: '52'}],
    fills: [{id: 'fill-1', order_id: 'order-1', action: 'buy', time: '2026-10-17T00:00:00Z', quantity: '10', price: '52', fees: '.1', net_pnl: null}],
    timing: {alert_to_gap_closed: {p50: 2400, samples: 1}, alert_to_first_fill: {p50: 800, samples: 1}}, outcomes: [{client_order_id: 'order-1', outcome: 'filled_before_gap', fills: []}], realized_pnl: null, exit_link_note: 'No explicit signal link for exit fills.', incomplete: false,
  } : {items: [{id: 'signal:s1', kind: 'signal', time: '2026-10-17T00:00:00Z', market: 'Home team wins', mode: 'live', decision: 'Tracked signal'}], has_more: false, note: 'Signals and evaluations are separate evidence.'}}));
  await page.getByRole('button', {name: 'Trades', exact: true}).click();
  await page.getByRole('button', {name: 'Signals', exact: true}).click();
  await page.getByRole('button', {name: 'Inspect evidence'}).click();
  await expect(page.getByText('Market matched', {exact: true}).locator('..')).toContainText('Not recorded');
  await page.getByRole('link', {name: 'order-1', exact: true}).first().click();
  await expect(page.locator('#evidence-order-1')).toBeVisible();
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.screenshot({path: 'test-results/opportunities-desktop.png', fullPage: true});
  const holdings = [0, 1].map(i => ({id: `p${i}`, ticker: i ? 'KX-away' : 'KX-home', market: i ? 'Away team wins' : 'Home team wins', venue: 'kalshi', side: 'yes', sport: 'basketball', mode: 'live', quantity: '10', cost: '5.2', entry_price: '52', entry_fees: '.1', entry_time: '2026-10-17T00:00:00Z', target: 70, bid: i ? null : 55, unrealized_pnl: i ? null : '.1', quote_status: i ? 'Unavailable' : 'Fresh', pending_exit: !!i, game_id: 'fixture-123', game_id_source: 'pinnacle', outcome: 'home', exit_state: i ? 'Waiting for liquidity' : 'Monitoring', uncertain_orders: i}));
  state.sockets[0].send(JSON.stringify({...snapshot(30), engine_online: true, engine_observed_at: Date.now() / 1000,
    positions: holdings, positions_total: 2, exposure: '10.40', uncertain_order_count: 1,
    venue_exposure: [{venue: 'kalshi', available_cash: '80', reserved_principal: '10', open_cost: '10.4', cash_observed_at: Date.now() / 1000}]}));
  await page.getByRole('button', {name: 'Positions', exact: true}).click();
  await page.getByRole('checkbox', {name: 'Group holdings by recorded game identity'}).check();
  await expect(page.getByRole('heading', {name: 'Game fixture-123 · live'})).toBeVisible();
  await expect(page.getByText('Waiting for liquidity', {exact: true})).toBeVisible();
  await page.screenshot({path: 'test-results/exposure-desktop.png', fullPage: true});
  await page.setViewportSize({width: 390, height: 844});
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.screenshot({path: 'test-results/exposure-mobile.png', fullPage: true});
  await page.getByRole('button', {name: 'Signals', exact: true}).click();
  await page.getByRole('button', {name: 'Inspect evidence'}).click();
  await expect(page.getByRole('region', {name: 'Opportunity evidence'})).toBeVisible();
  await expect(page.getByText('Market matched', {exact: true})).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.screenshot({path: 'test-results/opportunities-mobile.png', fullPage: true});
});

test("operating bar persists across pages and emergency confirmation exposes holdings", async ({ page }) => {
  const state = await backend(page);
  await page.route("**/api/operations", route => route.fulfill({json: {
    supervisor_online: true, engine_online: true, commands: [], reasons: [], mode: "live",
    trading_mode: "paused", ready: false, positions: 2, orders: 1, revision: "a",
  }}));
  state.sockets[0].send(JSON.stringify({...snapshot(10), engine_online: true, engine_observed_at: Date.now() / 1000,
    mode: "live", trading_mode: "paused", exposure: "42.50"}));
  const bar = page.getByRole("region", {name: "Operational status"});
  await expect(bar.getByText("Paused", {exact: true})).toBeVisible();
  for (const name of ["Trades", "Orders", "History", "Setup", "Connections", "Home"]) {
    await page.getByRole("button", {name, exact: true}).click();
    await expect(bar.getByRole("button", {name: "Pause entries"})).toBeVisible();
  }
  await bar.getByRole("button", {name: "Emergency exit…"}).click();
  const dialog = page.getByRole("dialog", {name: "Emergency exit all positions and shut down"});
  await expect(dialog).toContainText("Affected engine holdings: 2. Open orders: 1.");
  await expect(dialog).toContainText("$42.50");
  expect(state.commands).toHaveLength(0);
  await page.keyboard.press("Escape");
  await expect(dialog).not.toBeVisible();
  expect(state.commands).toHaveLength(0);
  await page.screenshot({path: "test-results/operating-bar-desktop.png", fullPage: true});
  await page.setViewportSize({width: 390, height: 844});
  await page.evaluate(() => window.scrollTo(0, 500));
  await expect(bar.getByRole("button", {name: "Pause entries"})).toBeInViewport();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.screenshot({path: "test-results/operating-bar-mobile.png"});
});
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
        values: { MIN_EDGE_THRESHOLD: .05, SPORTS_TO_MONITOR: [] },
        fields: { MIN_EDGE_THRESHOLD: { label: "Minimum edge", min: 0, max: 1, percent: true } },
        choices: {}, sports: [], overrides: [], invalid_overrides: [], environment_errors: [],
        environment_values: {}, required_connections: [], credentials: {}, connections: {},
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
  await expect(page.getByRole("button", { name: "Home", exact: true })).toBeVisible();
  await expect.poll(() => state.sockets.length).toBe(1);
  return state;
}

test("expired session returns to login when the stream disconnects", async ({ page }) => {
  const state = await backend(page);
  state.expired = true;
  state.sockets[0].close();
  await expect(page.getByLabel("Username")).toBeVisible();
  await expect(page.getByLabel("Password")).toBeVisible();
  await expect(page.getByRole("button", { name: "Home", exact: true })).toHaveCount(0);
});

test("interrupted command retries the identical ID and payload", async ({ page }) => {
  const state = await backend(page);
  // The engine controls are on Home, where the dashboard opens.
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
  await page.getByRole("button", { name: "Setup", exact: true }).click();
  await page.getByLabel(/Minimum edge/).fill("9");
  await page.getByRole("button", { name: "Save for next restart" }).click();
  await expect(page.getByText("Settings changed in another session. Reload saved settings.", { exact: true })).toBeVisible();
  await expect(page.getByLabel(/Minimum edge/)).toHaveValue("9");
  await expect(page.getByText("Unsaved changes", { exact: true })).toBeVisible();
  expect(state.saves).toHaveLength(1);
  expect(state.saves[0].revision).toBe("a");
});

test("charts render with axes and readouts and fit desktop and mobile", async ({ page }) => {
  const state = await backend(page);
  const day = (i: number) => `2026-10-${String(i + 1).padStart(2, "0")}`;
  const totals = (net: number, fills = 4) => ({ exit_fills: fills, accounted_fills: fills, missing_accounting: 0,
    net_pnl: net.toFixed(2), exit_fees: "0.40", win_rate: net > 0 ? 0.6 : 0.4 });
  const pnl = [4.2, -1.3, 6.8, 2.1, -3.4, 5.5, 0.9, -0.6, 7.3, 3.2, -2.2, 4.8, 1.1, 6.1];
  await page.route("**/api/analytics?**", route => route.fulfill({ json: {
    summary: totals(33.5, 56), generated_at: new Date().toISOString(), latency: null, competition: null, verification: null,
    daily: pnl.map((net, i) => ({ date: day(i), ...totals(net) })),
    by_sport: [{ sport: "soccer", mode: "live", ...totals(18.4) }, { sport: "tennis", mode: "live", ...totals(-3.1) },
      { sport: "basketball", mode: "live", ...totals(11.2) }, { sport: "esports_cs2", mode: "live", ...totals(7) }],
    by_reference_age: [{ bucket: "0-1 s", ...totals(21.5) }, { bucket: "1-3 s", ...totals(9.2) },
      { bucket: "3-5 s", ...totals(-2.4) }, { bucket: "Unknown", ...totals(5.2) }],
    skips: ["stale_pinnacle_reference", "spread_too_wide", "below_min_edge", "contract_rules_unverified", "no_executable_liquidity",
      "pinnodds_upstream_degraded", "devig_sensitive_edge", "stale_pinnacle_signal", "market_type_mismatch", "pinnacle_limit_missing"]
      .map((reason, i) => ({ stage: i === 7 ? "submission" : "evaluation", reason, count: 480 - i * 45 })),
  } }));
  const exits = pnl.map((net, i) => ({ id: `t${i}`, ticker: `KX-${i}`, market: `Game ${i} winner`, sport: "soccer", mode: "live",
    time: new Date(Date.UTC(2026, 9, 18, 12, i * 4)).toISOString(), quantity: "10", exit_price: "55", net_pnl: net.toFixed(2),
    reason: i % 3 ? "convergence" : "stop_loss", status: "closed" }));
  state.sockets[0].send(JSON.stringify({ ...snapshot(20), pnl_scopes: { all: { realized_exit_pnl: "33.50", exit_count: 14,
    accounted_exits: 14, recent_exits: exits } } }));
  const recent = page.getByRole("img", { name: /recent exit fill/ });
  await expect(recent).toBeVisible();
  await page.getByLabel(/^.*: \$7\.30, Game 8 winner/).focus();
  await expect(page.getByRole("status").filter({ hasText: "$7.30" })).toBeVisible();
  await page.screenshot({ path: "test-results/charts-home-desktop.png", fullPage: true });
  await page.getByRole("button", { name: "Analytics", exact: true }).click();
  await expect(page.getByRole("img", { name: "Cumulative realized profit or loss by day" })).toBeVisible();
  await expect(page.getByRole("list", { name: "Skipped entries by reason" }).getByRole("listitem")).toHaveCount(9);
  await page.getByRole("img", { name: "Cumulative realized profit or loss by day" }).focus();
  // The running total of the fourteen days.
  await expect(page.getByRole("status").filter({ hasText: "$34.50" })).toBeVisible();
  await page.screenshot({ path: "test-results/charts-analytics-desktop.png", fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.screenshot({ path: "test-results/charts-analytics-mobile.png", fullPage: true });
});
