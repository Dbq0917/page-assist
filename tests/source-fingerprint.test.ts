import assert from "node:assert/strict"
import { test } from "node:test"
import { createSourceFingerprint } from "../src/utils/source-fingerprint.ts"

test("source fingerprints are stable for unchanged content", async () => {
  const first = await createSourceFingerprint("same source content")
  const second = await createSourceFingerprint("same source content")
  assert.equal(first, second)
})

test("source fingerprints change when content changes", async () => {
  const first = await createSourceFingerprint("original source")
  const second = await createSourceFingerprint("replacement source")
  assert.notEqual(first, second)
})

test("missing source content has no fingerprint", async () => {
  assert.equal(await createSourceFingerprint(undefined), "")
  assert.equal(await createSourceFingerprint(""), "")
})
