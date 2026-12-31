import { normalizeOptionalLowercaseString } from "@openclaw/normalization-core/string-coerce";
import { removeDirectiveSpan, type DirectiveRemoval } from "./directive-parsing.js";

const INLINE_STATUS_RE = /(?<!\S)\/status(?=$|\s|:)(?:\s*:)?/i;

export function getStandaloneSlashCommandName(body: string): string | null {
  const match = body.trim().match(/^\/([^\s/:]+)(?::|\s|$)/u);
  return normalizeOptionalLowercaseString(match?.[1]) ?? null;
}

export function extractStatusDirective(
  body = "",
  onRemove?: DirectiveRemoval,
): {
  cleaned: string;
  hasDirective: boolean;
} {
  const match = INLINE_STATUS_RE.exec(body);
  return {
    cleaned: match
      ? removeDirectiveSpan(body, match.index, match.index + match[0].length, onRemove)
      : body,
    hasDirective: Boolean(match),
  };
}

export function stripInlineStatus(
  body: string,
  onRemove?: DirectiveRemoval,
): {
  cleaned: string;
  didStrip: boolean;
} {
  let cleaned = body;
  for (;;) {
    const parsed = extractStatusDirective(cleaned, onRemove);
    if (!parsed.hasDirective) {
      return { cleaned, didStrip: cleaned !== body };
    }
    cleaned = parsed.cleaned;
  }
}
