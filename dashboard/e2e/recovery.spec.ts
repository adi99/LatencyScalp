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
  await expect(section.getByLabel('Kalshi live bankroll').locator('.bankroll-value')).toHaveText('$110.00');
  await expect(section.getByRole('img')).toHaveCount(1);
  await section.getByText('Daily balances (3 days)').first().click();
  await expect(section.getByRole('cell', {name: '2026-10-18', exact: true}).first()).toBeVisible();
  await section.screenshot({path: 'test-results/bankroll-desktop.png'});
  await page.setViewportSize({width: 390, height: 844});
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await section.screenshot({path: 'test-results/bankroll-mobile.png'});
  // Paper trading never shows the funded account's balances; it gets its own equity panel.
  await page.getByLabel('Performance mode scope').selectOption('shadow');
  await expect(page.getByRole('region', { name: 'Paper equity' })).toBeVisible();
  await expect(section).toHaveCount(0);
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
  await expect(page.getByLabel('Available cash', {exact: true})).toContainText('$1,234.56');
  await page.screenshot({path: 'test-results/pnl-desktop.png', fullPage: true});
  await page.setViewportSize({width: 390, height: 844});
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.getByLabel('Performance mode scope').selectOption('shadow');
  await expect(page.getByLabel('Realized exit P&L', {exact: true})).toContainText('$50.00');
  await expect(page.getByLabel('Available cash', {exact: true})).not.toContainText('$1,234.56');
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
    supervisor_online: true, engine_online: true, instance: "engine-1", commands: [], reasons: [], mode: "live",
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
  await page.getByRole("button", { name: "Start Engine", exact: true }).click();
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

test("Live edge lists markets by net edge and fits mobile", async ({ page }) => {
  const state = await backend(page);
  const market = (ticker: string, team: string, sport: string, net: number | null, status: string, over = {}) => ({
    ticker, title: `${team} game`, team, sport, fair_cents: 65, bid_cents: 51, ask_cents: 52, spread_cents: 1, gap_cents: 13,
    net_edge_cents: net, to_threshold_cents: net == null ? null : 5 - net, pinnacle_age_seconds: 2, book_age_seconds: 0.4,
    status, last_decision: "rejected", last_reason: "edge_below_threshold", evaluated_at: Date.now() / 1000, ...over,
  });
  state.sockets[0].send(JSON.stringify({ ...snapshot(60), engine_online: true, engine_observed_at: Date.now() / 1000,
    live_edges: { min_edge_cents: 5, max_spread_cents: 3, max_reference_age_seconds: 5, markets: [
      market("KXNBAGAME-A", "Southern Utah", "basketball", 8.63, "entry", { last_decision: "candidate", last_reason: null }),
      market("KXCS2GAME-B", "DENDELE", "esports_cs2", 3.5, "near"),
      market("KXKHLGAME-C", "Dynamo Moscow", "ice_hockey", -30.6, "wide", { bid_cents: 59, ask_cents: 86, spread_cents: 27 }),
      market("KXATPCHALLENGERMATCH-D", "Wilson Leite", "tennis", null, "no_quote",
        { bid_cents: null, ask_cents: null, spread_cents: null, gap_cents: null }),
    ] } }));
  await page.getByRole("button", { name: "Trades", exact: true }).click();
  await page.getByRole("button", { name: "Live edge", exact: true }).click();
  const section = page.getByRole("region", { name: "Live edge" });
  await expect(section.getByRole("row").nth(1)).toContainText("Southern Utah");
  await expect(section.getByRole("row").nth(1)).toContainText("Entry edge");
  await expect(section.getByText("Spread too wide: 1")).toBeVisible();
  await page.screenshot({ path: "test-results/live-edge-desktop.png", fullPage: true });
  await section.getByLabel(/Entry and near only/).check();
  await expect(section.getByRole("row")).toHaveCount(3);
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.screenshot({ path: "test-results/live-edge-mobile.png", fullPage: true });
  expect(state.commands).toHaveLength(0);
});

test("Markout curves chart entries and split them by price age and sport", async ({ page }) => {
  await backend(page);
  const curve = (fills: number, means: number[], adverse: number) => ({ fills, horizons: [100, 1000, 5000, 30000].map((h, i) => ({
    horizon_ms: h, samples: fills, mean_cents: means[i], median_cents: means[i], adverse_share: adverse,
    mean_after_entry_fee_cents: means[i] - 1.7 })) });
  const totals = { exit_fills: 0, accounted_fills: 0, missing_accounting: 0, net_pnl: null, exit_fees: "0", win_rate: null };
  await page.route("**/api/analytics?**", route => route.fulfill({ json: {
    summary: totals, generated_at: new Date().toISOString(), latency: null, competition: null, verification: null,
    daily: [], by_sport: [], by_reference_age: [], skips: [],
    markouts: { horizons_ms: [100, 1000, 5000, 30000], entries: curve(84, [0.4, 2.3, 3.1, 1.6], 0.28),
      exits: curve(80, [0.1, 0.5, 0.3, -0.4], 0.4),
      by_sport: [{ sport: "basketball", ...curve(40, [0.6, 3.0, 4.1, 2.2], 0.2) }, { sport: "ice_hockey", ...curve(16, [-0.4, -1.1, -1.9, -2.6], 0.7) },
        { sport: "tennis", ...curve(28, [0.5, 2.6, 3.0, 2.1], 0.25) }],
      by_reference_age: [{ bucket: "Under 1 s", ...curve(38, [0.7, 3.2, 4.0, 2.4], 0.18) }, { bucket: "1–2.5 s", ...curve(30, [0.3, 2.0, 2.9, 1.5], 0.3) },
        { bucket: "2.5–5 s", ...curve(16, [-0.2, -0.6, -1.4, -2.0], 0.62) }],
      unclassified_samples: 0 },
  } }));
  await page.getByRole("button", { name: "Analytics", exact: true }).click();
  const section = page.getByRole("region", { name: "Markouts after fills" });
  await expect(section).toContainText("After 1 s: mean +2.3¢ over 84 entry fills, 28% adverse");
  await expect(section.getByRole("img", { name: "Mean entry markout by horizon" })).toBeVisible();
  await expect(section.getByRole("table", { name: "Price age" }).getByRole("row")).toHaveCount(4);
  await section.screenshot({ path: "test-results/markouts-desktop.png" });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await section.screenshot({ path: "test-results/markouts-mobile.png" });
});

test("Opportunity funnel opens reasons and near misses", async ({ page }) => {
  await backend(page);
  const totals = { exit_fills: 0, accounted_fills: 0, missing_accounting: 0, net_pnl: null, exit_fees: "0", win_rate: null };
  const step = (key: string, label: string, passed: number, reasons: [string, number][]) =>
    ({ key, label, passed, stopped: reasons.reduce((n, [, c]) => n + c, 0), reasons: reasons.map(([reason, count]) => ({ reason, count })) });
  await page.route("**/api/analytics?**", route => route.fulfill({ json: {
    summary: totals, generated_at: new Date().toISOString(), latency: null, competition: null, verification: null,
    daily: [], by_sport: [], by_reference_age: [], skips: [], markouts: null,
    funnel: { evaluated: 4812, near_miss_cents: 2, near_miss_count: 312, steps: [
      step("market_data", "Market data available", 4690, [["orderbook_snapshot_missing", 98], ["market_not_in_index", 24]]),
      step("edge", "Net edge clears the minimum", 214, [["edge_below_threshold", 4401], ["devig_sensitive_edge", 75]]),
      step("signal", "Signal and contract checks", 121, [["stale_pinnacle_reference", 61], ["contract_rules_unverified", 32]]),
      step("verification", "Current price verified", 88, [["current_price_unverified", 33]]),
      step("sizing", "Sized against liquidity and value", 41, [["no_executable_liquidity", 29], ["execution_value_insufficient", 18]]),
      step("other", "Other checks", 41, []),
      step("scoring", "Ranked for execution", 35, [["score_below_threshold", 6]]),
      step("submission", "Passed the final check before sending", 27, [["stale_pinnacle_signal", 8]])],
      outcomes: { orders_sent: 27, orders_filled: 19, exit_fills: 31, profitable_exit_fills: 18 },
      near_misses: [{ time: new Date().toISOString(), ticker: "KXNBAGAME-A", team: "Southern Utah", sport: "basketball",
        fair_cents: 34.6, bid_cents: 29, ask_cents: 30, net_edge_cents: 3.4, minimum_edge_cents: 5 }] },
  } }));
  await page.getByRole("button", { name: "Analytics", exact: true }).click();
  const section = page.getByRole("region", { name: "Opportunity funnel" });
  await expect(section).toContainText("Most are lost at net edge clears the minimum (4,476 of 4,812)");
  await section.getByRole("button", { name: /Net edge clears the minimum/ }).click();
  await expect(section.getByRole("table", { name: "Near misses" })).toContainText("Southern Utah");
  await section.screenshot({ path: "test-results/funnel-desktop.png" });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await section.screenshot({ path: "test-results/funnel-mobile.png" });
});

test("Signal detail draws the timeline with Kalshi quotes", async ({ page }) => {
  await backend(page);
  const t0 = Date.now() / 1000 - 60;
  await page.route("**/api/opportunities?**", route => {
    const url = new URL(route.request().url());
    if (url.searchParams.get("id")) return route.fulfill({ json: {
      id: "signal:s1", kind: "signal", ticker: "KXNBAGAME-A", source_age_ms: 180, source_age_note: "Cross-clock",
      fair_probability: 0.65, decision_book: { bid: 50, ask: 52 }, execution_values: [], reasons: [], orders: [], fills: [],
      timing: null, outcomes: [], incomplete: false, realized_pnl: null, exit_link_note: "",
      stages: [{ label: "Alert received", time: t0 + 0.18 }],
      timeline: { fair_cents: 65, entry_price_cents: 52, start: t0, end: t0 + 21,
        stages: [{ label: "Pinnacle moved", time: t0, cross_clock: true }, { label: "Alert received", time: t0 + 0.18 },
          { label: "Edge checked", time: t0 + 0.186 }, { label: "Order sent", time: t0 + 0.24 },
          { label: "Bought 10 at 52¢", time: t0 + 0.41 }, { label: "Position exited", time: t0 + 21 }],
        quotes: [{ time: t0 + 0.18, bid: 50, ask: 52 }, { time: t0 + 0.9, bid: 54, ask: 56 }, { time: t0 + 2.4, bid: 58, ask: 60 },
          { time: t0 + 6, bid: 62, ask: 63 }, { time: t0 + 18, bid: 63, ask: 64 }],
        markers: [{ label: "Someone else traded", time: t0 + 0.35, price: 52 }, { label: "Kalshi converged", time: t0 + 6, price: 63 }] },
    } });
    return route.fulfill({ json: { items: [{ id: "signal:s1", kind: "signal", time: new Date(t0 * 1000).toISOString(),
      market: "KXNBAGAME-A", mode: "shadow", decision: "Tracked signal" }], has_more: false, note: "" } });
  });
  await page.getByRole("button", { name: "Trades", exact: true }).click();
  await page.getByRole("button", { name: "Signals", exact: true }).click();
  await page.getByRole("button", { name: "Inspect evidence" }).click();
  const evidence = page.getByRole("region", { name: "Opportunity evidence" });
  await expect(evidence.getByRole("table", { name: "Signal events" })).toContainText("+240 ms");
  await evidence.locator(".signal-timeline").screenshot({ path: "test-results/timeline-desktop.png" });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await evidence.locator(".signal-timeline").screenshot({ path: "test-results/timeline-mobile.png" });
});

test("Match review pairs names and Alerts show runbooks, on desktop and mobile", async ({ page }) => {
  await backend(page);
  await page.route("**/api/match-review", route => route.fulfill({ json: {
    engine_online: true, error: null, path: "C:/bot/data/esports-team-aliases.json", engine_path: "data/esports-team-aliases.json",
    groups: [["Natus Vincere", "NAVI"]],
    rejections: [
      { event_id: "7", sport: "esports_cs2", home: "Ninjas In Pyjamas", away: "Liquid", starts_utc: "2026-11-25T10:30:00Z",
        game_date_et: "2026-11-25", reason: "no_match", candidates: [
          { event_ticker: "KXCS2GAME-26NOV250530TLNIP", outcomes: ["Liquid", "NIP"], start_time_utc: "2026-11-25T10:30:00Z", start_time_exact: true },
          { event_ticker: "KXCS2GAME-26NOV250530CWGOSH", outcomes: ["GOSH", "Chinggis Warriors"], start_time_utc: "2026-11-25T10:30:00Z", start_time_exact: true }] },
      { event_id: "8", sport: "esports_dota2", home: "OG", away: "Aurora", starts_utc: "2026-11-24T17:30:00Z",
        game_date_et: "2026-11-24", reason: "start_time_mismatch", candidates: [
          { event_ticker: "KXDOTA2GAME-26NOV241200AUROG", outcomes: ["OG", "Aurora"], start_time_utc: "2026-11-24T12:00:00Z", start_time_exact: true }] }],
  } }));
  await page.getByRole("button", { name: "Setup", exact: true }).click();
  await page.getByRole("button", { name: "Match review", exact: true }).click();
  const review = page.getByRole("region", { name: "Esports match review" });
  await review.getByRole("button", { name: /Same match: pair names/ }).first().click();
  await review.getByLabel("Kalshi name for Ninjas In Pyjamas").selectOption("1");
  await expect(review.getByText("Saves: Ninjas In Pyjamas = NIP")).toBeVisible();
  await page.screenshot({ path: "test-results/match-review-desktop.png", fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.setViewportSize({ width: 1280, height: 900 });

  const item = (code: string, title: string, severity: string, active = false, delay = 0) =>
    ({ code, title, severity, runbook: "Free space on the data volume now: delete old backups or logs.", deliver: true, delay_seconds: delay, active, known: true });
  await page.route("**/api/alerts", route => route.fulfill({ json: {
    pending: 0, channels: { webhook: false, telegram: true, ntfy: true }, delivery: { configured: false, pending: 0, error: null, channel_errors: {} },
    recommended: {}, alerts: [item("disk_space_exhaustion", "Disk space is running out", "urgent", true),
      item("engine_unreachable", "The trading engine is not responding", "urgent"),
      item("pipeline_latency", "The bot is processing alerts slowly", "warning", false, 300),
      item("portfolio_loss_cooldown", "Cooling down after consecutive losses", "info", false, 900)] } }));
  await page.getByRole("button", { name: "Alerts", exact: true }).click();
  await expect(page.getByRole("region", { name: "Active alerts" })).toContainText("What to do: Free space");
  await page.screenshot({ path: "test-results/alerts-desktop.png", fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.screenshot({ path: "test-results/alerts-mobile.png", fullPage: true });
});

test("Home shows pipeline health in data-flow order and the paper equity curve", async ({ page }) => {
  const state = await backend(page);
  const stage = (key: string, label: string, status: string, rate: number | null, unit: string, errors: number, errorsLabel: string,
                 ms: number | null, msLabel: string, note: string | null = null) =>
    ({ key, label, status, rate: { value: rate, unit }, errors: { value: errors, label: errorsLabel }, latency: { value_ms: ms, label: msLabel }, note });
  const day = (i: number) => new Date(Date.now() - (13 - i) * 86400000).toISOString().slice(0, 10);
  let total = 0;
  const realized = [3.2, -1.1, 4.4, 0.8, -2.5, 5.1, 1.9, -0.7, 3.3, 2.2, -1.4, 4.0, 1.5, 0.6].map((pnl, i) => {
    total += pnl;
    return { day: day(i), net_realized_pnl: pnl.toFixed(2), cumulative: total.toFixed(2) };
  });
  state.sockets[0].send(JSON.stringify({ ...snapshot(70), engine_online: true, engine_observed_at: Date.now() / 1000,
    ledger: "shadow", trading_mode: "active", ready: true, paper_account: { starting_balance: 1000 }, realized_history: realized,
    health_row: [
      stage("pinnodds", "Pinnodds odds stream", "ok", 38, "alerts/min", 0, "dropped (1 min)", 1400, "since last alert"),
      stage("matching", "Matching and pricing", "ok", 41, "lookups/min", 0, "SportsMeld failures (1 min)", 6.2, "alert → decision p95", "3 games waiting for a match"),
      stage("kalshi", "Kalshi order books", "warn", 2210, "updates/min", 2, "sequence gaps (1 min)", 3.4, "message wait p95", "Book updates were missed or are queuing"),
      stage("orders", "Orders", "ok", 1, "sent (1 min)", 0, "rejected (1 min)", 84, "acknowledgement p95")] }));
  const health = page.getByRole("region", { name: "Pipeline health" });
  await expect(health.getByText("Kalshi order books: degraded")).toBeVisible();
  await expect(page.getByRole("region", { name: "Paper equity" })).toContainText("Starting balance $1,000.00");
  await health.screenshot({ path: "test-results/health-row-desktop.png" });
  await page.getByRole("region", { name: "Paper equity" }).screenshot({ path: "test-results/paper-equity-desktop.png" });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await health.screenshot({ path: "test-results/health-row-mobile.png" });
});

test("A fresh hosted install asks for the setup code and signs in", async ({ page }) => {
  let created: unknown = null;
  await page.route("**/api/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname === "/api/session/setup" && route.request().method() === "GET")
      return route.fulfill({ json: { setup_required: true } });
    if (url.pathname === "/api/session/setup") {
      created = route.request().postDataJSON();
      return route.fulfill({ json: { authenticated: true, key: "k", username: "owner" } });
    }
    if (url.pathname === "/api/snapshot" && !created) return route.fulfill({ status: 401, body: "" });
    return route.fulfill({ json: {} });
  });
  await page.goto("/");
  const form = page.getByRole("form", { name: "Create admin login" });
  await expect(form).toBeVisible();
  await page.screenshot({ path: "test-results/first-run-setup-desktop.png" });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.screenshot({ path: "test-results/first-run-setup-mobile.png", fullPage: true });
  await page.getByLabel("Setup code").fill("ABCD-EFGH-JKLM-NPQR");
  await page.getByLabel("Username").fill("owner");
  await page.getByLabel(/^Password \(/).fill("a long hosted password");
  await page.getByLabel("Password again").fill("a long hosted password");
  await page.getByRole("button", { name: /Create admin login/ }).click();
  await expect(form).toBeHidden();
  expect(created).toEqual({ code: "ABCD-EFGH-JKLM-NPQR", username: "owner", password: "a long hosted password" });
});

test("Dark theme follows the system, switches from the sidebar and is remembered", async ({ page }) => {
  await page.emulateMedia({ colorScheme: "dark" });
  const errors: string[] = [];
  page.on("pageerror", error => errors.push(error.message));
  const state = await backend(page);
  const totals = (net: number) => ({ exit_fills: 4, accounted_fills: 4, missing_accounting: 0, net_pnl: net.toFixed(2),
    exit_fees: "0.40", win_rate: net > 0 ? 0.6 : 0.4 });
  await page.route("**/api/analytics?**", route => route.fulfill({ json: {
    summary: totals(9.6), generated_at: new Date().toISOString(), latency: null, competition: null, verification: null,
    daily: [4.2, -1.3, 6.8, 2.1, -3.4, 1.2].map((net, i) => ({ date: `2026-11-${String(i + 15)}`, ...totals(net) })),
    by_sport: [{ sport: "soccer", mode: "shadow", ...totals(6.4) }, { sport: "tennis", mode: "shadow", ...totals(-1.1) }],
    by_reference_age: [{ bucket: "0-1 s", ...totals(7.5) }, { bucket: "1-3 s", ...totals(-2.4) }],
    skips: [{ stage: "evaluation", reason: "spread_too_wide", count: 120 }, { stage: "evaluation", reason: "below_min_edge", count: 80 }],
  } }));
  const background = () => page.evaluate(() => getComputedStyle(document.documentElement).backgroundColor);
  const dark = await background();
  state.sockets[0].send(JSON.stringify({ ...snapshot(80), engine_online: true, engine_observed_at: Date.now() / 1000, ledger: "shadow",
    trading_mode: "active", ready: true, paper_account: { starting_balance: 1000 },
    realized_history: [{ day: "2026-11-20", net_realized_pnl: "4", cumulative: "4" }, { day: "2026-11-21", net_realized_pnl: "-1.5", cumulative: "2.5" }] }));
  await expect(page.getByRole("region", { name: "Paper equity" })).toBeVisible();
  await page.screenshot({ path: "test-results/dark-home.png", fullPage: true });
  for (const section of ["Trades", "Analytics", "Setup"]) {
    await page.getByRole("button", { name: section, exact: true }).click();
    await page.screenshot({ path: `test-results/dark-${section.toLowerCase()}.png`, fullPage: true });
  }
  expect(errors).toEqual([]);
  // System → light → dark → system.
  await page.getByRole("button", { name: /^System theme/ }).click();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "light");
  const light = await background();
  expect(light).toBe("rgb(244, 246, 250)");
  expect(dark).not.toBe(light);
  await page.getByRole("button", { name: /^Light theme/ }).click();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
  await page.emulateMedia({ colorScheme: "light" });
  expect(await background()).toBe(dark);  // an explicit choice beats the system
  await page.reload();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
  await page.getByRole("button", { name: /^Dark theme/ }).click();
  await expect(page.locator("html")).not.toHaveAttribute("data-theme", /.+/);
  expect(await background()).toBe(light);
});

test("Telegram Find my chat fills in the chat ID on desktop and mobile", async ({ page }) => {
  await backend(page);
  let lookedUp: unknown = null;
  await page.route("**/api/settings", route => route.fulfill({ json: {
    revision: "a", applied_revision: null, engine_online: false, reasons: [],
    values: {}, fields: {}, choices: {}, sports: [], overrides: [], invalid_overrides: [], environment_errors: [],
    environment_values: {}, required_connections: [], credentials: { telegram: false },
    connections: { telegram: ["TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"] },
    optional_connection_fields: {}, setting_connection_fields: [],
  } }));
  await page.route("**/api/connections/telegram/chats", route => {
    lookedUp = route.request().postDataJSON();
    return route.fulfill({ json: { chats: [{ id: "42", name: "Adi", type: "private" },
      { id: "-100777", name: "Bot alerts", type: "supergroup" }], message: "Found 2 chats; choose yours." } });
  });
  await page.getByRole("button", { name: "Setup", exact: true }).click();
  await page.getByRole("button", { name: "Connections", exact: true }).click();
  await page.getByLabel(/Bot token/).fill("123456789:AAHxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx");
  await page.getByRole("button", { name: "Find my chat" }).click();
  await page.getByRole("button", { name: /Bot alerts/ }).click();
  await expect(page.getByRole("status").filter({ hasText: "Chat ID filled in for Bot alerts" })).toBeVisible();
  await expect(page.getByLabel(/Chat ID/)).toHaveValue("-100777");
  expect(lookedUp).toEqual({ token: "123456789:AAHxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx" });
  const card = page.locator("form.product-card").filter({ hasText: "Telegram alerts" });
  await card.screenshot({ path: "test-results/telegram-find-chat-desktop.png" });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await card.screenshot({ path: "test-results/telegram-find-chat-mobile.png" });
});

test("Support link and the thank-you card on Home, light, dark and mobile", async ({ page }) => {
  await page.addInitScript(() => localStorage.setItem("latencyscalp.support",
    JSON.stringify({ firstLive: Date.now() - 40 * 86400000, remindAfter: 0, never: false, shown: [] })));
  const state = await backend(page);
  const now = new Date();
  const lastMonth = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth() - 1, 15)).toISOString().slice(0, 10);
  const exits = { exit_count: 42, accounted_exits: 42, realized_exit_pnl: "12.40", recent_exits: [] };
  const history = [{ day: lastMonth, net_realized_pnl: "6.20", cumulative: "6.20" }];
  // Paper trading never asks, even with a good month behind it.
  state.sockets[0].send(JSON.stringify({ ...snapshot(90), ledger: "shadow", daily_pnl: "3.20", realized_history: history,
    pnl_scopes: { all: exits, shadow: exits } }));
  const card = page.getByRole("region", { name: "Support LatencyScalp" });
  await expect(page.getByRole("region", { name: "Pipeline health" })).toBeVisible();
  await expect(card).toHaveCount(0);
  state.sockets[0].send(JSON.stringify({ ...snapshot(91), ledger: "live", mode: "live", daily_pnl: "3.20",
    realized_history: history, pnl_scopes: { all: exits, live: exits } }));
  await expect(card).toContainText("A positive");
  await card.screenshot({ path: "test-results/support-card-light.png" });
  await page.getByRole("button", { name: "Support LatencyScalp" }).click();
  const dialog = page.getByRole("dialog", { name: "Support LatencyScalp" });
  await expect(dialog.getByRole("link", { name: /Sponsor monthly/ })).toHaveAttribute("href", "https://github.com/sponsors/adi99");
  await page.screenshot({ path: "test-results/support-dialog-light.png" });
  await page.keyboard.press("Escape");
  await expect(dialog).toHaveCount(0);
  await page.emulateMedia({ colorScheme: "dark" });
  await card.screenshot({ path: "test-results/support-card-dark.png" });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await card.screenshot({ path: "test-results/support-card-mobile.png" });
  await card.getByRole("button", { name: "Close" }).click();
  await expect(card).toHaveCount(0);
});
