export async function readBody(response: Response, limit: number): Promise<string> {
  const reader = response.body?.getReader();
  if (!reader) throw new Error("empty HTTP response");
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let raw = "";
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) return raw + decoder.decode();
      limit -= value.byteLength;
      if (limit < 0) throw new Error("HTTP response too large");
      raw += decoder.decode(value, { stream: true });
    }
  } catch (error) {
    void reader.cancel().catch(() => {});
    throw error;
  } finally {
    reader.releaseLock();
  }
}
