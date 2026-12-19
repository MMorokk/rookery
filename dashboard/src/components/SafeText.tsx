import type { CSSProperties } from "react";

/**
 * Strips C0/C1 control characters (preserving `\n` and `\t`) and Unicode bidi
 * override characters (Trojan-Source protection) from untrusted text.
 */
export function sanitizeUntrustedText(input: string): string {
  return (
    input
      .replace(/\r\n?/g, "\n")
      // Strip C0 controls except \t (0x09) and \n (0x0A), plus DEL and C1 controls.
      // eslint-disable-next-line no-control-regex
      .replace(/[\u0000-\u0008\u000B-\u001F\u007F-\u009F]/g, "")
      // Strip Unicode bidirectional control characters that could spoof code/diffs.
      .replace(/[\u202A-\u202E\u2066-\u2069]/g, "")
  );
}

export interface SafeTextProps {
  text: string | null | undefined;
  as?: "span" | "p" | "pre" | "code" | "div";
  className?: string;
  style?: CSSProperties;
  fallback?: string;
}

/**
 * Renders untrusted agent/model/peer text strictly as a React text node.
 * Never injects raw HTML, never parses HTML or Markdown, and never turns
 * untrusted content into executable links or markup.
 */
export function SafeText({ text, as = "span", className, style, fallback = "—" }: SafeTextProps) {
  const safe = text === null || text === undefined ? fallback : sanitizeUntrustedText(text);
  const Tag = as;
  return (
    <Tag className={className} style={style}>
      {safe}
    </Tag>
  );
}
