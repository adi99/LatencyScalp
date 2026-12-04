// @vitest-environment jsdom
import React from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { PasswordConfirmation } from "../src/Account";
import { apiFetch, setConfirmer } from "../src/session";
import { FirstRunSetup } from "../src/FirstRunSetup";

describe("Session", () => {
  const flush = () => act(async () => {});
  let calls: string[];
  beforeEach(() => {
    calls = [];
    const attempts = new Map<string, number>();
    vi.stubGlobal("fetch", vi.fn(async (url: string) => {
      calls.push(url);
      if (url === "/api/session/confirm") return new Response("{}", { status: 200 });
      const count = (attempts.get(url) || 0) + 1;
      attempts.set(url, count);
      return new Response("{}", { status: count === 1 ? 428 : 200 });
    }));
  });
  afterEach(() => {
    cleanup();
    setConfirmer(null);
    vi.unstubAllGlobals();
  });
  function submitPassword() {
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "test password" } });
    fireEvent.click(screen.getByRole("button", { name: "Confirm", exact: true }));
  }

  it("completes concurrent confirmation requests in order, including their retries", async () => {
    render(<PasswordConfirmation />);
    const first = apiFetch("/first", { method: "PUT" });
    const second = apiFetch("/second", { method: "PUT" });
    await flush();
    expect(screen.getAllByRole("dialog")).toHaveLength(1);
    submitPassword();
    await flush();
    expect((await first).status).toBe(200);
    expect(calls).toEqual(["/first", "/second", "/api/session/confirm", "/first"]);
    expect((screen.getByLabelText("Password") as HTMLInputElement).value).toBe("");
    submitPassword();
    await flush();
    expect((await second).status).toBe(200);
    expect(calls.slice(-2)).toEqual(["/api/session/confirm", "/second"]);
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("cancelling one request allows the next request to finish", async () => {
    render(<PasswordConfirmation />);
    const first = apiFetch("/first");
    const second = apiFetch("/second");
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    await flush();
    expect((await first).status).toBe(428);
    submitPassword();
    await flush();
    expect((await second).status).toBe(200);
    expect(calls.filter((url) => url === "/first")).toHaveLength(1);
  });

  it("unmounting cancels both the active and queued confirmations", async () => {
    const view = render(<PasswordConfirmation />);
    const first = apiFetch("/first");
    const second = apiFetch("/second");
    await flush();
    view.unmount();
    expect((await Promise.all([first, second])).map((r) => r.status)).toEqual([428, 428]);
    expect(calls).toEqual(["/first", "/second"]);
  });

  it("a failed confirmation request does not poison the queue", async () => {
    const original = globalThis.fetch;
    let fail = true;
    vi.stubGlobal("fetch", (url: string, init?: RequestInit) => {
      if (url === "/api/session/confirm" && fail) {
        fail = false;
        return Promise.reject(new Error("offline"));
      }
      return original(url, init);
    });
    render(<PasswordConfirmation />);
    const first = apiFetch("/first").catch((error: Error) => error.message);
    const second = apiFetch("/second");
    await flush();
    submitPassword();
    await flush();
    expect(await first).toBe("offline");
    submitPassword();
    await flush();
    expect((await second).status).toBe(200);
  });
});

describe("First-run setup", () => {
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
});
