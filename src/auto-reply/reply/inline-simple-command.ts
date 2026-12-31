import { removeDirectiveSpan, type DirectiveRemoval } from "./directive-parsing.js";

const INLINE_SIMPLE_COMMAND_RE = /(?<!\S)\/(?:help|commands|whoami|id)(?=$|\s|:)/i;

export function extractInlineSimpleCommand(
  body?: string,
  onRemove?: DirectiveRemoval,
): {
  command: string;
  cleaned: string;
} | null {
  if (!body) {
    return null;
  }
  const match = INLINE_SIMPLE_COMMAND_RE.exec(body);
  if (!match) {
    return null;
  }
  const alias = match[0].toLowerCase();
  const command = alias === "/id" ? "/whoami" : alias;
  if (command === "/commands" && /^\s*\/commands\s+\S/iu.test(body)) {
    return null;
  }
  const cleaned = removeDirectiveSpan(body, match.index, match.index + match[0].length, onRemove);
  return { command, cleaned };
}
