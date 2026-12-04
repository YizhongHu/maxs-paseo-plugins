import { closeSync, constants, fstatSync, openSync, readFileSync } from "node:fs";
import { OWNER_ONLY_FILE } from "./private-json.server";

export class OwnerOnlyFileError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "OwnerOnlyFileError";
  }
}

// Open once, validate the opened inode, and read from that same descriptor. O_NOFOLLOW prevents
// a symlink at open time; O_NONBLOCK prevents a raced replacement with a FIFO from blocking here.
export function readOwnerOnlyFile(file: string): string | undefined {
  let fd: number | undefined;
  try {
    try {
      fd = openSync(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
      throw new OwnerOnlyFileError("owner-only file could not be opened");
    }
    const stat = fstatSync(fd);
    if (!stat.isFile() || (stat.mode & 0o777) !== OWNER_ONLY_FILE) throw new OwnerOnlyFileError("owner-only file permissions are invalid");
    if (typeof process.getuid === "function" && stat.uid !== process.getuid()) throw new OwnerOnlyFileError("owner-only file owner is invalid");
    return readFileSync(fd, "utf8");
  } catch (error) {
    if (error instanceof OwnerOnlyFileError) throw error;
    throw new OwnerOnlyFileError("owner-only file is unreadable");
  } finally {
    if (fd !== undefined) {
      try { closeSync(fd); } catch { /* preserve the read result or typed read error */ }
    }
  }
}
