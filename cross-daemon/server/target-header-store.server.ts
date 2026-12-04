import { join } from "node:path";
import { z } from "zod";
import { type PasswordSealer, sealedPasswordSchema } from "./password-sealer.server";
import { writePrivateJson } from "./private-json.server";
import { readOwnerOnlyFile } from "./owner-only-file.server";

export const TARGET_HEADERS_FILE = "target-headers.json";

const storedHeadersSchema = z.record(z.string(), z.record(z.string(), sealedPasswordSchema));

// Target authorization values use the same daemon-key-backed sealer as relay passwords.
export function createTargetHeaderStore(stateDir: string, sealer: PasswordSealer) {
  const file = join(stateDir, TARGET_HEADERS_FILE);
  const readSealed = () => {
    let text: string | undefined;
    try { text = readOwnerOnlyFile(file); } catch { return {}; }
    if (text === undefined) return {};
    try {
      const parsed = storedHeadersSchema.safeParse(JSON.parse(text));
      return parsed.success ? parsed.data : {};
    } catch {
      return {};
    }
  };
  const read = (name: string): Record<string, string> => {
    const target = readSealed()[name] ?? {};
    return Object.fromEntries(Object.entries(target).flatMap(([reference, sealed]) => {
      const value = sealer.open(sealed);
      return value === null ? [] : [[reference, value] as const];
    }));
  };
  return {
    read,
    write(name: string, reference: string, value: string | null) {
      const all = readSealed();
      const current = { ...(all[name] ?? {}) };
      if (value === null) delete current[reference];
      else current[reference] = sealer.seal(value);
      if (Object.keys(current).length === 0) delete all[name];
      else all[name] = current;
      writePrivateJson(file, all);
    },
  };
}
