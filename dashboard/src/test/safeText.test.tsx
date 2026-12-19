import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { render } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { SafeText, sanitizeUntrustedText } from "../components/SafeText";

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url));

function collectSourceFiles(dir: string): string[] {
  const entries = fs.readdirSync(dir, { withFileTypes: true });
  const files: string[] = [];
  for (const entry of entries) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      if (entry.name === "test") continue;
      files.push(...collectSourceFiles(full));
    } else if (/\.(ts|tsx)$/.test(entry.name)) {
      files.push(full);
    }
  }
  return files;
}

describe("SafeText untrusted output guard", () => {
  it("renders HTML/XSS payloads strictly as escaped plain text nodes", () => {
    const payloads = [
      `<script>window.__xss = true;</script>`,
      `<img src="x" onerror="window.__xss = true" />`,
      `<svg onload="alert(1)"><a href="javascript:alert(1)">click</a></svg>`,
      `<iframe src="javascript:alert(1)"></iframe>`,
    ];

    for (const payload of payloads) {
      const { container } = render(<SafeText text={payload} as="pre" />);
      expect(container.querySelector("script")).toBeNull();
      expect(container.querySelector("img")).toBeNull();
      expect(container.querySelector("svg")).toBeNull();
      expect(container.querySelector("a")).toBeNull();
      expect(container.querySelector("iframe")).toBeNull();
      expect(container.textContent).toBe(payload);
    }
  });

  it("strips dangerous control characters and bidi overrides while preserving newlines and tabs", () => {
    const raw = "line1\r\n\tline2\u0000\u0007\u001b[31mred\u202Espoof\u2066end";
    const cleaned = sanitizeUntrustedText(raw);
    expect(cleaned).toBe("line1\n\tline2[31mredspoofend");
  });

  it("contains zero raw HTML sinks anywhere in dashboard/src", () => {
    const srcDir = path.resolve(TEST_DIR, "..");
    const files = collectSourceFiles(srcDir);
    expect(files.length).toBeGreaterThan(0);

    const forbidden = [
      /dangerouslySetInnerHTML/,
      /\.innerHTML\b/,
      /\.outerHTML\b/,
      /document\.write\b/,
      /\beval\s*\(/,
      /\bnew Function\b/,
    ];

    for (const file of files) {
      const content = fs.readFileSync(file, "utf8");
      for (const pattern of forbidden) {
        expect(content, `${path.basename(file)} matched ${pattern}`).not.toMatch(pattern);
      }
    }
  });
});
