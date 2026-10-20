// @vitest-environment jsdom
import React from "react";
import {afterEach, expect, it, vi} from "vitest";
import {act, cleanup, fireEvent, render, screen} from "@testing-library/react";
import {Deployment} from "../src/Deployment";
afterEach(() => {cleanup(); vi.unstubAllGlobals();});
const data = {jobs: [], releases: [], connections: {kalshi: true, polymarket: false}, ssh_available: true};

it("requires explicit review confirmation before submitting a job", async () => {
  const fetch = vi.fn(async (path: string) => new Response(JSON.stringify(
    path.endsWith("/review") ? {review_token: "review", fingerprints: ["SHA256:verified"], revision: "12",
      effect: "Engine stopped", exposure: "Exposure unknown", access: "ssh tunnel"} :
    path.endsWith("/jobs") ? {id: "job", action: "check", target: {host: "server"}, state: "queued", created_at: 1, message: "Accepted only", evidence: {}} : data)));
  vi.stubGlobal("fetch", fetch);
  render(<Deployment />); await act(async () => {});
  await act(async () => {fireEvent.click(screen.getByText("Review check"));});
  expect((screen.getByText("Confirm and run check") as HTMLButtonElement).disabled).toBe(true);
  expect(fetch.mock.calls.filter(([path]) => path.endsWith("/jobs"))).toHaveLength(0);
  fireEvent.click(screen.getByLabelText(/I verified the host fingerprint/));
  await act(async () => {fireEvent.click(screen.getByText("Confirm and run check"));});
  expect(screen.getByText(/check · server · queued/)).toBeTruthy();
});

it("invalidates review when target changes and labels missing release approval", async () => {
  vi.stubGlobal("fetch", vi.fn(async (path: string) => new Response(JSON.stringify(path.endsWith("/review") ?
    {review_token: "r", fingerprints: [], revision: 1, effect: "", exposure: "", access: ""} : data))));
  render(<Deployment />); await act(async () => {});
  await act(async () => {fireEvent.click(screen.getByText("Review check"));});
  fireEvent.change(screen.getByLabelText("Server hostname or IPv4"), {target: {value: "changed"}});
  expect(screen.queryByText("Confirm and run check")).toBeNull();
  fireEvent.change(screen.getByLabelText("Action"), {target: {value: "install"}});
  expect(screen.getByText(/No approved releases/)).toBeTruthy();
  expect((screen.getByLabelText(/polymarket — not saved/) as HTMLInputElement).disabled).toBe(true);
});
