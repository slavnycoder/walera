export interface Frame {
  event: string;
  data: string;
}

/**
 * Reads the subset of SSE that Walera sends: "\n" line ends and one data line
 * per frame. Yields null for a heartbeat. Aborting ends the sequence.
 */
export async function* readFrames(
  body: ReadableStream<Uint8Array>,
  signal: AbortSignal,
  onBytes: () => void,
): AsyncGenerator<Frame | null> {
  const reader = body.getReader();
  const cancel = () => void reader.cancel().catch(() => {});
  signal.addEventListener("abort", cancel);
  const decoder = new TextDecoder();
  let line: string[] = []; // a frame can be 10 MiB in many chunks: join once
  let event = "";
  let data = "";
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return;
      onBytes();
      const pieces = decoder.decode(value, { stream: true }).split("\n");
      const rest = pieces.pop()!;
      for (const piece of pieces) {
        line.push(piece);
        const text = line.join("");
        line = [];
        if (text.startsWith(":")) yield null;
        else if (text.startsWith("event: ")) event = text.slice(7);
        else if (text.startsWith("data: ")) data = text.slice(6);
        else if (text === "") {
          if (event) yield { event, data };
          event = data = "";
        }
        if (signal.aborted) return;
      }
      line.push(rest);
    }
  } finally {
    signal.removeEventListener("abort", cancel);
    cancel();
  }
}
