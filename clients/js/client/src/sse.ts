export interface Frame {
  event: string;
  data: string;
}

/**
 * Reads the subset of SSE that Walera sends: "\n" line ends and one data line
 * per frame. Yields null for a heartbeat. Only an abort releases the body, so the
 * caller aborts when it is done; frames already read may still follow.
 */
export async function* readFrames(
  body: ReadableStream<Uint8Array>,
  signal: AbortSignal,
  onBytes: () => void,
): AsyncGenerator<Frame | null> {
  const reader = body.getReader();
  const cancel = () => void reader.cancel().catch(() => {});
  signal.addEventListener("abort", cancel);
  if (signal.aborted) cancel();
  const decoder = new TextDecoder();
  let line = "";
  let event = "";
  let data = "";
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return;
    onBytes();
    const lines = decoder.decode(value, { stream: true }).split("\n");
    lines[0] = line + lines[0];
    line = lines.pop()!;
    for (const text of lines) {
      if (text.startsWith(":")) yield null;
      else if (text.startsWith("event: ")) event = text.slice(7);
      else if (text.startsWith("data: ")) data = text.slice(6);
      else if (text === "") {
        if (event) yield { event, data };
        event = data = "";
      }
    }
  }
}
