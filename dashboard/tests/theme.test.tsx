// @vitest-environment jsdom
import { afterEach, describe, expect, it } from "vitest";
import { THEME_LABEL, nextTheme, saveTheme, storedTheme } from "../src/theme";

afterEach(() => { localStorage.clear(); delete document.documentElement.dataset.theme; });

describe("theme", () => {
  it("cycles system, light and dark", () => {
    expect([nextTheme("system"), nextTheme("light"), nextTheme("dark")]).toEqual(["light", "dark", "system"]);
    expect(THEME_LABEL.dark).toBe("Dark theme");
  });

  it("applies and remembers an explicit choice, and forgets it for the system", () => {
    expect(storedTheme()).toBe("system");
    saveTheme("dark");
    expect(document.documentElement.dataset.theme).toBe("dark");
    expect(storedTheme()).toBe("dark");
    saveTheme("system");
    expect(document.documentElement.dataset.theme).toBeUndefined();
    expect(localStorage.getItem("latencyscalp.theme")).toBeNull();
  });

  it("ignores unknown stored values", () => {
    localStorage.setItem("latencyscalp.theme", "sepia");
    expect(storedTheme()).toBe("system");
  });
});
