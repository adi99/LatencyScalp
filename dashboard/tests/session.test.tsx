// @vitest-environment jsdom
import React from "react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { PasswordConfirmation } from "../src/Account";
import { apiFetch, setConfirmer } from "../src/session";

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
