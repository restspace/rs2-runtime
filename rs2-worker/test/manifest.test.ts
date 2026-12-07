// The code-module manifest on the Worker host, held to the vectors the Rust
// side checks in `rs2-core/tests/manifest_vectors.rs`.

import { describe, expect, it } from "vitest";

import vectors from "../../conformance/manifest-vectors.json";
import { allowedMethods, parseManifest, routeOf, versionWith } from "../src/runtime/manifest";
import type { Manifest } from "../src/runtime/manifest";
import type { Json, JsonObject } from "../src/runtime/error";

const v = vectors as unknown as JsonObject;

function parsed(): Manifest {
  const r = parseManifest(v.manifest!);
  if ("err" in r) throw new Error(r.err.join("; "));
  return r.ok;
}

describe("manifest vectors", () => {
  it("routes like the Rust host", () => {
    const m = parsed();
    for (const c of v.routes as JsonObject[]) {
      const got = routeOf(m, c.path as string);
      if (c.template === null) {
        expect(got, String(c.path)).toBeUndefined();
      } else {
        expect(got?.route.template, String(c.path)).toBe(c.template);
        expect(Object.fromEntries(got!.params), String(c.path)).toEqual(c.params);
      }
    }
    for (const c of v.allow as JsonObject[]) {
      const r = m.routes.find((x) => x.template === c.template)!;
      expect(allowedMethods(r)).toEqual(c.methods);
    }
  });

  it("rejects the invalid manifests", () => {
    for (const c of v.invalid as JsonObject[]) {
      const doc: JsonObject = { name: "x", kind: (c.kind as Json) ?? "service", engine: "js" };
      if (c.paths !== undefined) doc.paths = c.paths;
      if (c.extra) Object.assign(doc, c.extra as JsonObject);
      expect("err" in parseManifest(doc), String(c.why)).toBe(true);
    }
  });

  it("hashes versions like the Rust host", async () => {
    for (const c of v.versions as JsonObject[]) {
      expect(await versionWith(c.bundle as string, c.manifest!)).toBe(c.version);
    }
  });
});
