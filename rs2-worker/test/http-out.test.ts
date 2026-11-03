// The outbound HTTP adapter sends a body's media type as Content-Type when the
// message carries no explicit header — a guest's `ctx.request` body holds its
// media type on the body, and strict APIs (Turnstile siteverify) refuse a body
// without one.
import { afterEach, describe, expect, it, vi } from "vitest";

import { FetchHttpOut } from "../src/capabilities/fetch-http-out";
import { Body } from "../src/runtime/body";
import { MediaType } from "../src/runtime/media-type";
import { Message } from "../src/runtime/message";

function captureFetch(): { sent: () => Request } {
  let last: Request | undefined;
  vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    last = new Request(input as RequestInfo, init);
    return new Response("{}", { status: 200, headers: { "content-type": "application/json" } });
  });
  return {
    sent: () => {
      if (!last) throw new Error("fetch was not called");
      return last;
    },
  };
}

describe("FetchHttpOut content type", () => {
  afterEach(() => vi.restoreAllMocks());

  it("sends a JSON body's media type as Content-Type", async () => {
    const cap = captureFetch();
    const msg = Message.request("POST", "https://api.example.test/v1", "t1");
    msg.body = Body.fromJson({ a: 1 });
    await new FetchHttpOut().request(msg);
    expect(cap.sent().headers.get("content-type")).toMatch(/^application\/json/);
    expect(await cap.sent().text()).toBe('{"a":1}');
  });

  it("sends a form body's media type", async () => {
    const cap = captureFetch();
    const msg = Message.request("POST", "https://api.example.test/v1", "t1");
    msg.body = Body.fromString("a=1", new MediaType("application/x-www-form-urlencoded"));
    await new FetchHttpOut().request(msg);
    expect(cap.sent().headers.get("content-type")).toBe("application/x-www-form-urlencoded");
  });

  it("keeps an explicit Content-Type header", async () => {
    const cap = captureFetch();
    const msg = Message.request("POST", "https://api.example.test/v1", "t1");
    msg.setHeader("content-type", "text/csv");
    msg.body = Body.fromJson({ a: 1 });
    await new FetchHttpOut().request(msg);
    expect(cap.sent().headers.get("content-type")).toBe("text/csv");
  });

  it("adds nothing to a bodiless request", async () => {
    const cap = captureFetch();
    await new FetchHttpOut().request(Message.request("GET", "https://api.example.test/v1", "t1"));
    expect(cap.sent().headers.has("content-type")).toBe(false);
  });
});
