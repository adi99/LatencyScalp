// @vitest-environment jsdom
import React from "react";
import {afterEach, expect, it, vi} from "vitest";
import {act, cleanup, fireEvent, render, screen} from "@testing-library/react";
import {Deployment} from "../src/Deployment";
afterEach(() => {cleanup(); vi.unstubAllGlobals();});
const data = {jobs: [], releases: [], connections: {kalshi: true, polymarket: false}, ssh_available: true};
const reviewed = {target: {host: "server"}, action: "check", connections: []};

it("requires explicit review confirmation before submitting a job", async () => {
  const fetch = vi.fn(async (path: string) => new Response(JSON.stringify(
    path.endsWith("/review") ? {...reviewed, review_token: "review", fingerprints: ["SHA256:verified"], revision: "12",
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
    {...reviewed, review_token: "r", fingerprints: [], revision: 1, effect: "", exposure: "", access: ""} : data))));
  render(<Deployment />); await act(async () => {});
  await act(async () => {fireEvent.click(screen.getByText("Review check"));});
  fireEvent.change(screen.getByLabelText("Server hostname or IPv4"), {target: {value: "changed"}});
  expect(screen.queryByText("Confirm and run check")).toBeNull();
  fireEvent.change(screen.getByLabelText("Action"), {target: {value: "install"}});
  expect(screen.getByText(/No approved releases/)).toBeTruthy();
  expect((screen.getByLabelText(/polymarket — not saved/) as HTMLInputElement).disabled).toBe(true);
});

it("discards a pending review when the form changes", async () => {
  let resolve!: (value: Response) => void;
  vi.stubGlobal("fetch", vi.fn((path: string) => path.endsWith("/review") ?
    new Promise<Response>(done => {resolve = done;}) : Promise.resolve(new Response(JSON.stringify(data)))));
  render(<Deployment />); await act(async () => {});
  fireEvent.click(screen.getByText("Review check"));
  fireEvent.change(screen.getByLabelText("Server hostname or IPv4"), {target: {value: "server-b"}});
  await act(async () => {resolve(new Response(JSON.stringify({...reviewed, review_token: "old", fingerprints: [], connections: []})));});
  expect(screen.queryByLabelText("Deployment review")).toBeNull();
});

it("renders the immutable server response in the confirmation", async () => {
  vi.stubGlobal("fetch", vi.fn(async (path: string) => new Response(JSON.stringify(path.endsWith("/review") ?
    {...reviewed, action: "install", connections: ["kalshi"], review_token: "r", fingerprints: [], revision: 1} : data))));
  render(<Deployment />); await act(async () => {});
  await act(async () => {fireEvent.click(screen.getByText("Review check"));});
  expect(screen.getByText("Confirm install on server")).toBeTruthy();
  expect(screen.getByText(/Connections to transfer: kalshi/)).toBeTruthy();
  expect(screen.getByText("Confirm and run install")).toBeTruthy();
});
