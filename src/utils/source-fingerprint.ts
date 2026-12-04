const fnv1a = (input: string): string => {
  let hash = 0x811c9dc5
  for (let i = 0; i < input.length; i++) {
    hash ^= input.charCodeAt(i)
    hash = Math.imul(hash, 0x01000193)
  }
  return `fnv1a-${(hash >>> 0).toString(16).padStart(8, "0")}`
}

export const createSourceFingerprint = async (
  content?: string | null
): Promise<string> => {
  if (!content) {
    return ""
  }

  try {
    if (globalThis.crypto?.subtle) {
      const digest = await globalThis.crypto.subtle.digest(
        "SHA-256",
        new TextEncoder().encode(content)
      )
      return Array.from(new Uint8Array(digest), (byte) =>
        byte.toString(16).padStart(2, "0")
      ).join("")
    }
  } catch {
    // Fall back to a deterministic non-cryptographic fingerprint.
  }

  return fnv1a(content)
}
