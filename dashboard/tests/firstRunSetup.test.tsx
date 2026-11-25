// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { FirstRunSetup } from "../src/FirstRunSetup";

afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

function fill(code = "ABCD-EFGH-JKLM-NPQR", password = "a long hosted password", again = password) {
  fireEvent.change(screen.getByLabelText("Setup code"), { target: { value: code } });
  fireEvent.change(screen.getByLabelText("Username"), { target: { value: "owner" } });
  fireEvent.change(screen.getByLabelText(/^Password \(/), { target: { value: password } });
  fireEvent.change(screen.getByLabelText("Password again"), { target: { value: again } });
  fireEvent.click(screen.getByRole("button", { name: /Create admin login/ }));
}

describe("first-run setup", () => {
  it("creates the admin login with the setup code and signs in", async () => {
    const fetch = vi.fn(async () => new Response(JSON.stringify({ authenticated: true, key: "session-key" }), { status: 200 }));
    vi.stubGlobal("fetch", fetch);
    const done = vi.fn();
    render(<FirstRunSetup onDone={done} />);
    expect(screen.getByText(/Docker Manager/)).toBeTruthy();
    fill();
    await vi.waitFor(() => expect(done).toHaveBeenCalledWith("session-key"));
    const [url, init] = fetch.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("/api/session/setup");
    expect(JSON.parse(String(init.body))).toEqual({ code: "ABCD-EFGH-JKLM-NPQR", username: "owner", password: "a long hosted password" });
  });

  it("checks the passwords match before sending", () => {
    const fetch = vi.fn();
    vi.stubGlobal("fetch", fetch);
    render(<FirstRunSetup onDone={vi.fn()} />);
    fill(undefined, "a long hosted password", "a different password!");
    expect(screen.getByRole("alert").textContent).toContain("do not match");
    expect(fetch).not.toHaveBeenCalled();
  });

  it("explains a wrong code and an existing account", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => new Response("Wrong setup code", { status: 403 })));
    render(<FirstRunSetup onDone={vi.fn()} />);
    fill();
    expect((await screen.findByRole("alert")).textContent).toContain("Wrong setup code");
    cleanup();
    vi.stubGlobal("fetch", vi.fn(async () => new Response("exists", { status: 409 })));
    render(<FirstRunSetup onDone={vi.fn()} />);
    fill();
    expect((await screen.findByRole("alert")).textContent).toContain("already exists");
  });
});
